//! Linux child setup. Only the single-threaded, freshly forked process runs
//! this code, before logger threads, application callbacks or accepting I/O.
use super::Result;
use crate::config::{ProcessConfig, WorkerCredentials, WorkerLimits};
use std::io;

// Linux capget/capset v3, pid = 0 selects the calling thread. Each data
// record has effective, permitted and inheritable masks for 32 capability bits.
const SELF_V3: [u32; 2] = [0x2008_0522, 0];
const CAP_KILL: u32 = 1 << 5;

/// Check in the supervisor before every fork. Dropping to a different UID
/// without permission to signal it would make rollback and forced stop hang.
pub(super) fn check_supervision(worker_uid: u32) -> Result<()> {
    // SAFETY: both calls return the calling process's credentials.
    let (real, effective) = unsafe { (libc::getuid(), libc::geteuid()) };
    require_signal_access(real, effective, worker_uid, || {
        let mut header = SELF_V3;
        let mut data = [[0_u32; 3]; 2];
        // SAFETY: the header and output records match the capability ABI above.
        check(
            unsafe {
                libc::syscall(libc::SYS_capget, header.as_mut_ptr(), data.as_mut_ptr())
                    as libc::c_int
            },
            "capget",
        )?;
        Ok(data[0][0])
    })
}

fn require_signal_access(
    real: u32,
    effective: u32,
    target: u32,
    effective_caps: impl FnOnce() -> Result<u32>,
) -> Result<()> {
    // setresuid sets both worker real and saved IDs to the target. Linux
    // accepts either of the sender's real/effective IDs for that comparison.
    if target != real && target != effective && effective_caps()? & CAP_KILL == 0 {
        return Err(format!(
            "process.worker_identity: master requires CAP_KILL to signal workers with uid {target}"
        )
        .into());
    }
    Ok(())
}

pub(super) fn apply(process: &ProcessConfig, cpu: Option<usize>, master_pid: i32) -> Result<()> {
    if let Some(cpu) = cpu {
        crate::affinity::apply(cpu)?;
    }
    // Resource setup may require privileges that the worker will no longer
    // have. Any error aborts this child, never the active generation.
    set_limits(process.worker_limits)?;
    if let Some(identity) = process.worker_identity {
        drop_credentials(identity)?;
    }

    // Changing credentials clears PDEATHSIG. Arm it *after* the last change
    // and check the parent in case it died during the fork/setup window.
    // SAFETY: scalar prctl arguments only, and getppid has no preconditions.
    unsafe {
        check(
            libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL as libc::c_ulong),
            "PR_SET_PDEATHSIG",
        )?;
        if libc::getppid() != master_pid {
            return Err("master exited during worker setup".into());
        }
    }
    Ok(())
}

fn check(rc: libc::c_int, operation: &str) -> Result<()> {
    if rc != 0 {
        return Err(format!("{operation}: {}", io::Error::last_os_error()).into());
    }
    Ok(())
}

// Both preflights run single-threaded. Linux 6.2+ reports the open-FD
// bitmap population as the directory size. This is not an atomic snapshot
// against concurrent open/close. Always resample before the next fork.
pub(super) fn descriptor_budget_used() -> io::Result<usize> {
    const FDS: &str = "/proc/self/fd";
    let size = std::fs::metadata(FDS)
        .ok()
        .filter(|m| m.is_dir())
        .map(|m| m.len());
    count_with_reserve(size, || {
        // The directory is itself open throughout enumeration.
        std::fs::read_dir(FDS)?.try_fold(0, |n, entry| entry.map(|_| n + 1))
    })
}

fn count_with_reserve(
    size: Option<u64>,
    scan: impl FnOnce() -> io::Result<usize>,
) -> io::Result<usize> {
    match size {
        Some(n) if n > 0 => Ok(usize::try_from(n).unwrap_or(usize::MAX).saturating_add(1)),
        _ => scan(),
    }
}

fn set_limits(limits: WorkerLimits) -> Result<()> {
    if let Some(nofile) = limits.nofile {
        // The inherited listeners and mailbox are already open. Reserve at
        // least an epoll descriptor and room to accept a connection. Include
        // the temporary directory descriptor as a conservative extra slot.
        let needed = (descriptor_budget_used()? as u64).saturating_add(2);
        if nofile < needed {
            return Err(format!(
                "process.worker_limits.nofile needs at least {needed}, got {nofile}"
            )
            .into());
        }
    }
    for (resource, name, configured) in [
        (libc::RLIMIT_NOFILE, "RLIMIT_NOFILE", limits.nofile),
        (libc::RLIMIT_NPROC, "RLIMIT_NPROC", limits.nproc),
        (libc::RLIMIT_CPU, "RLIMIT_CPU", limits.cpu_seconds),
        (libc::RLIMIT_CORE, "RLIMIT_CORE", limits.core_bytes),
        (libc::RLIMIT_FSIZE, "RLIMIT_FSIZE", limits.file_size_bytes),
        (libc::RLIMIT_AS, "RLIMIT_AS", limits.address_space_bytes),
    ] {
        let Some(value) = configured else { continue };
        if u128::from(value) >= u128::from(libc::RLIM_INFINITY) {
            return Err(format!("{name} must be a finite native limit").into());
        }
        let limit = libc::rlimit {
            rlim_cur: value as libc::rlim_t,
            rlim_max: value as libc::rlim_t,
        };
        // SAFETY: known resource ID and fully initialized input structure.
        check(unsafe { libc::setrlimit(resource, &limit) }, name)?;
    }
    Ok(())
}

fn drop_credentials(WorkerCredentials { uid, gid }: WorkerCredentials) -> Result<()> {
    // SAFETY: no supplementary group entries, IDs were validated (including
    // the -1 sentinel). Change real/effective/saved IDs before starting threads.
    unsafe {
        check(libc::setgroups(0, std::ptr::null()), "setgroups")?;
        check(libc::setresgid(gid, gid, gid), "setresgid")?;
        check(libc::setresuid(uid, uid, uid), "setresuid")?;
    }

    // Do not depend on the launcher's securebits/keepcaps settings. Clear
    // effective, permitted and inheritable sets, including the upper 32 bits.
    let mut header = SELF_V3;
    let data = [[0_u32; 3]; 2];
    // SAFETY: both buffers have the exact UAPI layout and live for this call.
    unsafe {
        check(
            libc::syscall(libc::SYS_capset, header.as_mut_ptr(), data.as_ptr()) as libc::c_int,
            "capset",
        )?;
        check(
            libc::prctl(
                libc::PR_SET_NO_NEW_PRIVS,
                1 as libc::c_ulong,
                0 as libc::c_ulong,
                0 as libc::c_ulong,
                0 as libc::c_ulong,
            ),
            "PR_SET_NO_NEW_PRIVS",
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fd_budget_keeps_directory_reserve_and_falls_back_on_old_procfs() {
        assert_eq!(
            count_with_reserve(Some(100_000), || panic!("unexpected FD walk")).unwrap(),
            100_001
        );
        for missing in [Some(0), None] {
            assert_eq!(count_with_reserve(missing, || Ok(8)).unwrap(), 8);
            assert!(
                count_with_reserve(missing, || Err(io::ErrorKind::PermissionDenied.into()))
                    .is_err()
            );
        }
    }

    #[test]
    fn only_cross_uid_supervision_requires_effective_kill_capability() {
        for target in [1000, 2000] {
            require_signal_access(1000, 2000, target, || panic!("same UID needs no capget"))
                .unwrap();
        }
        let error = require_signal_access(0, 0, 1000, || Ok(!CAP_KILL)).unwrap_err();
        assert!(error.to_string().contains("CAP_KILL"));
        require_signal_access(0, 0, 1000, || Ok(CAP_KILL)).unwrap();
        assert!(require_signal_access(0, 0, 1000, || Err("capget denied".into())).is_err());
    }
}
