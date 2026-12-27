//! Linux child setup. Only the single-threaded, freshly forked process runs
//! this code, before logger threads, application callbacks or accepting I/O.
use super::Result;
use crate::config::{ProcessConfig, WorkerCredentials, WorkerLimits};
use std::io;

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

fn set_limits(limits: WorkerLimits) -> Result<()> {
    if let Some(nofile) = limits.nofile {
        // The inherited listeners and mailbox are already open. Reserve at
        // least an epoll descriptor and room to accept a connection. Include
        // the temporary directory descriptor as a conservative extra slot.
        let needed = std::fs::read_dir("/proc/self/fd")?.count() as u64 + 2;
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
    // Linux capset v3 UAPI: header { u32 version, i32 pid (0 = self) },
    // followed by two { u32 effective, permitted, inheritable } records.
    let mut header = [0x2008_0522_u32, 0];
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
