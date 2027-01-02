//! Linux supervisor. The master is deliberately single-threaded: no fork+exec.
mod acceptor;
mod master;
pub(crate) mod ownership;
pub use master::status::{
    ManagedUdpStatus, MasterState, ReloadMode, ReloadResult, ReloadStatus, RuntimeStatus, UdpPhase,
    WorkerState, WorkerStatus, status,
};
mod policy;
mod protocol;
mod udp;
mod udp_channel;
mod worker;

use crate::{config::ConfigSource, module::Registry};
use std::{
    fs::{File, OpenOptions},
    io::{Read, Write},
    os::{
        fd::AsRawFd,
        unix::fs::{MetadataExt, OpenOptionsExt},
    },
    path::Path,
};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const MAX_PID_BYTES: u64 = 32;

#[derive(Clone, Copy, Debug)]
pub enum Control {
    Reload,
    Stop,
    ReloadIfChanged,
    Reopen,
}

/// Success acknowledges signal delivery. The master handles commands asynchronously.
pub fn control(path: &Path, command: Control) -> std::result::Result<i32, String> {
    (|| -> Result<i32> {
        let (_file, pid) = running_master(path)?;
        crate::platform::send_signal(
            pid,
            match command {
                Control::Reload => libc::SIGHUP,
                Control::ReloadIfChanged => libc::SIGUSR1,
                Control::Reopen => libc::SIGUSR2,
                Control::Stop => libc::SIGQUIT,
            },
        )?;
        Ok(pid)
    })()
    .map_err(|e| e.to_string())
}

// Probe only a fresh open, never the master's lock shared during an upgrade.
fn probe_master_lock(file: &File) -> std::io::Result<bool> {
    // SAFETY: file remains open throughout the nonblocking probe.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_SH | libc::LOCK_NB) } == 0 {
        // A concurrent fork may keep the file description alive. Do not let
        // this read-only check prevent the next master from taking LOCK_EX.
        // SAFETY: we just acquired the shared lock on this descriptor.
        if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_UN) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        return Ok(false);
    }
    let error = std::io::Error::last_os_error();
    if error.kind() == std::io::ErrorKind::WouldBlock {
        Ok(true)
    } else {
        Err(error)
    }
}

fn running_master(path: &Path) -> Result<(File, i32)> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_NOCTTY)
        .open(path)?;
    // A stale/unlocked PID file must never select an unrelated process.
    if !probe_master_lock(&file)? {
        return Err("pid file is not locked by a running master".into());
    }
    let mut text = String::new();
    (&file).take(MAX_PID_BYTES + 1).read_to_string(&mut text)?;
    let pid: i32 = text.trim().parse()?;
    if pid <= 1 || text.len() as u64 > MAX_PID_BYTES || !file.metadata()?.is_file() {
        return Err("invalid master pid".into());
    }
    Ok((file, pid))
}

// Both abstract supervisor sockets authenticate the process on the other end.
fn peer_pid(socket: &socket2::Socket) -> std::io::Result<i32> {
    let mut cred = libc::ucred {
        pid: 0,
        uid: 0,
        gid: 0,
    };
    let mut len = size_of_val(&cred) as libc::socklen_t;
    // SAFETY: both outputs are writable and the socket is live for the call.
    if unsafe {
        libc::getsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            std::ptr::addr_of_mut!(cred).cast(),
            &mut len,
        )
    } != 0
    {
        return Err(std::io::Error::last_os_error());
    }
    if len as usize != size_of_val(&cred)
        || cred.pid <= 1
        || cred.pid == std::process::id() as i32
        || cred.uid != unsafe { libc::geteuid() }
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "peer must be another process with the same effective UID",
        ));
    }
    Ok(cred.pid)
}

pub fn is_alive(pid: i32) -> bool {
    pid > 1
        && (unsafe { libc::kill(pid, 0) } == 0
            || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM))
}

pub fn run(path: &Path, registry: Registry) -> std::result::Result<(), String> {
    master::run(path, registry, None).map_err(|e| e.to_string())
}

/// Take over a running Linux master's TCP and UDP listeners in this foreground process.
/// The caller must meet the same single-threaded requirements as [run].
pub fn upgrade(
    path: &Path,
    pid_file: &Path,
    registry: Registry,
) -> std::result::Result<(), String> {
    master::run(path, registry, Some(pid_file)).map_err(|e| format!("upgrade: {e}"))
}

fn require_single_thread() -> Result<()> {
    if std::fs::read_dir("/proc/self/task")?.count() != 1 {
        return Err("direct fork requires a single-threaded master; start threads only inside worker Module::start".into());
    }
    Ok(())
}

// Restore the library caller's thread signal mask once supervision has ended.
struct SignalMask(libc::sigset_t);
impl SignalMask {
    fn save() -> Result<Self> {
        let mut mask = unsafe { std::mem::zeroed() };
        let rc = unsafe { libc::pthread_sigmask(libc::SIG_SETMASK, std::ptr::null(), &mut mask) };
        if rc != 0 {
            return Err(std::io::Error::from_raw_os_error(rc).into());
        }
        Ok(Self(mask))
    }
}
impl Drop for SignalMask {
    fn drop(&mut self) {
        unsafe {
            libc::pthread_sigmask(libc::SIG_SETMASK, &self.0, std::ptr::null_mut());
        }
    }
}

// Keep the inode persistent: unlink-on-exit lets competing masters lock different
// inodes for the same path when one contender opened the old inode before unlink.
struct PidFile {
    file: File,
}
impl PidFile {
    fn prepare(path: &Path, configs: &[ConfigSource]) -> Result<Self> {
        Self::open(path, configs, true)
    }

    fn open(path: &Path, configs: &[ConfigSource], create: bool) -> Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(create)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK | libc::O_NOCTTY)
            .open(path)?;
        // Compare the opened inode before any truncation or write. Path equality
        // cannot detect hard links or a configuration opened through a symlink.
        let pid_metadata = file.metadata()?;
        if !pid_metadata.is_file() {
            return Err("PID path must be a regular file".into());
        }
        if configs
            .iter()
            .any(|source| source.id == (pid_metadata.dev(), pid_metadata.ino()))
        {
            return Err("PID file must not refer to the configuration file".into());
        }
        Ok(Self { file })
    }

    // Lock only after log identity checks. Control clients use the lock as
    // evidence of a live master, so don't hold it over slow sink preparation
    // while a stale PID is still present.
    fn publish(&self) -> Result<()> {
        if unsafe { libc::flock(self.file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err(format!(
                "master already running or cannot lock PID file: {}",
                std::io::Error::last_os_error()
            )
            .into());
        }
        self.file.set_len(0)?;
        writeln!(&self.file, "{}", std::process::id())?;
        self.file.sync_all()?;
        Ok(())
    }
}
/// Query the PID-file lock rather than kill(pid, 0), which also sees zombies.
/// PID files are persistent; a stopped master leaves an unlocked, stale file.
pub fn is_master_running(path: &Path) -> bool {
    let Ok(file) = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
    else {
        return false;
    };
    probe_master_lock(&file).unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::symlink, time::SystemTime};

    #[test]
    fn pid_file_protects_config_inodes_and_preserves_normal_locking() {
        if crate::tests::isolate_lock_test(
            "process::tests::pid_file_protects_config_inodes_and_preserves_normal_locking",
        ) {
            return;
        }
        let unique = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "maia-pid-config-inodes-{}-{unique}",
            std::process::id()
        ));
        fs::create_dir(&dir).unwrap();
        let config = dir.join("maia.toml");
        let original = b"[process]\nworkers = 1\n";
        fs::write(&config, original).unwrap();
        let hard = dir.join("maia.hard");
        let symbolic = dir.join("maia.symlink");
        fs::hard_link(&config, &hard).unwrap();
        symlink(&config, &symbolic).unwrap();
        let dotted = dir.join(".").join("maia.toml");
        for alias in [&config, &hard, &dotted] {
            for entry in [&config, &symbolic] {
                let error = PidFile::prepare(alias, &[ConfigSource::open(entry).unwrap().1])
                    .err()
                    .unwrap();
                assert!(
                    error
                        .to_string()
                        .contains("PID file must not refer to the configuration file"),
                    "{error}"
                );
                assert_eq!(fs::read(&config).unwrap(), original);
                assert!(
                    !is_master_running(alias),
                    "rejection must not retain a lock"
                );
            }
        }
        // PID symlinks remain rejected by O_NOFOLLOW, without changing their target.
        let inputs = [ConfigSource::open(&config).unwrap().1];
        assert!(PidFile::prepare(&symbolic, &inputs).is_err());
        assert_eq!(fs::read(&config).unwrap(), original);

        // A distinct inode may be created/reused, stays locked, and persists on drop.
        let pid_path = dir.join("master.pid");
        for _ in 0..2 {
            let pid_file = PidFile::prepare(&pid_path, &inputs).unwrap();
            // A child of a control client can retain its probe descriptor
            // across the next master's attempt to publish.
            let probe = File::open(&pid_path).unwrap();
            let inherited = probe.try_clone().unwrap();
            assert!(!probe_master_lock(&probe).unwrap());
            drop(probe);
            pid_file.publish().unwrap();
            drop(inherited);
            let contents = format!("{}\n", std::process::id());
            assert_eq!(fs::read_to_string(&pid_path).unwrap(), contents);
            assert!(is_master_running(&pid_path));
            assert!(
                PidFile::prepare(&pid_path, &inputs)
                    .unwrap()
                    .publish()
                    .is_err()
            );
            assert_eq!(fs::read_to_string(&pid_path).unwrap(), contents);
            assert_eq!(fs::read(&config).unwrap(), original);
            // A bounded read must never turn the numeric prefix of a
            // corrupted file into a valid control or upgrade target.
            fs::write(&pid_path, format!("{contents:32}invalid")).unwrap();
            assert!(running_master(&pid_path).is_err());
            fs::write(&pid_path, &contents).unwrap();
            drop(pid_file);
            assert!(pid_path.exists());
            assert!(!is_master_running(&pid_path));
        }
        fs::remove_dir_all(&dir).unwrap();
    }
}
