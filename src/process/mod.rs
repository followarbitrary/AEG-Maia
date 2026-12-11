//! Linux supervisor. The master is deliberately single-threaded: no fork+exec.
mod acceptor;
mod master;
mod protocol;
mod worker;

use crate::module::Registry;
use std::{
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    os::{fd::AsRawFd, unix::fs::OpenOptionsExt},
    path::Path,
};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Clone, Copy, Debug)]
pub enum Control {
    Reload,
    Stop,
}

/// Sends a signal only. A successful reload command does not imply config acceptance.
pub fn control(path: &Path, command: Control) -> std::result::Result<i32, String> {
    (|| -> Result<i32> {
        let mut file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path)?;
        // A stale/unlocked pid file must never be used to signal an unrelated PID.
        if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_SH | libc::LOCK_NB) } == 0 {
            return Err("pid file is not locked by a running master".into());
        }
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::WouldBlock {
            return Err(error.into());
        }
        let mut text = String::new();
        file.read_to_string(&mut text)?;
        let pid: i32 = text.trim().parse()?;
        if pid <= 1 {
            return Err("invalid master pid".into());
        }
        crate::platform::send_signal(
            pid,
            match command {
                Control::Reload => libc::SIGHUP,
                Control::Stop => libc::SIGQUIT,
            },
        )?;
        Ok(pid)
    })()
    .map_err(|e| e.to_string())
}

pub fn is_alive(pid: i32) -> bool {
    pid > 1
        && (unsafe { libc::kill(pid, 0) } == 0
            || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM))
}

pub fn run(path: &Path, registry: Registry) -> std::result::Result<(), String> {
    master::run(path, registry).map_err(|e| e.to_string())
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
    fn acquire(path: &Path) -> Result<Self> {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(path)?;
        if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err(format!(
                "master already running or cannot lock {}: {}",
                path.display(),
                std::io::Error::last_os_error()
            )
            .into());
        }
        file.set_len(0)?;
        file.seek(SeekFrom::Start(0))?;
        writeln!(file, "{}", std::process::id())?;
        file.sync_all()?;
        Ok(Self { file })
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
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_SH | libc::LOCK_NB) };
    rc != 0 && std::io::Error::last_os_error().kind() == std::io::ErrorKind::WouldBlock
}
