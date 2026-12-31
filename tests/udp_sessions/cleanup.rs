//! The standalone suite owns exactly one master process group at a time.
use super::*;
use std::io::ErrorKind;

pub(super) struct Directory(PathBuf);

impl Directory {
    pub(super) fn new(request: bool) -> Self {
        let mut suffix = 0;
        loop {
            let path = std::env::temp_dir().join(format!(
                "maia-sessions-{}-{request}-{suffix}",
                std::process::id()
            ));
            match fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(e) if e.kind() == ErrorKind::AlreadyExists => suffix += 1,
                Err(e) => panic!("cannot create {}: {e}", path.display()),
            }
        }
    }
}

impl std::ops::Deref for Directory {
    type Target = Path;
    fn deref(&self) -> &Path {
        &self.0
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        // Closing a Windows job can leave a worker's directory handle
        // alive briefly. Never reuse the previous test's signal files.
        let end = Instant::now() + Duration::from_secs(2);
        while let Err(e) = fs::remove_dir_all(&self.0) {
            if e.kind() == ErrorKind::NotFound {
                break;
            }
            if Instant::now() >= end {
                eprintln!("failed to clean {}: {e}", self.display());
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
    }
}

#[cfg(windows)]
pub(super) fn reap(child: &mut Child) {
    // Closing the master's job terminates its workers as well.
    if !matches!(child.try_wait(), Ok(Some(_))) {
        let _ = child.kill();
        let _ = child.wait();
    }
}

#[cfg(target_os = "linux")]
pub(super) fn reap(child: &mut Child) {
    let group = -(child.id() as i32);
    if !matches!(child.try_wait(), Ok(Some(_))) {
        // SAFETY: the master was spawned with process_group(0).
        unsafe { libc::kill(group, libc::SIGKILL) };
        let _ = child.wait();
    }
    // Also handle a master that exited on its own before panic unwinding.
    // Only signal a surviving group if we still have a child in it.
    let end = Instant::now() + Duration::from_secs(2);
    while Instant::now() < end {
        // SAFETY: a negative PID selects only this test's process group.
        let pid = unsafe { libc::waitpid(group, std::ptr::null_mut(), libc::WNOHANG) };
        if pid < 0 {
            if std::io::Error::last_os_error().kind() == ErrorKind::Interrupted {
                continue;
            }
            return;
        }
        if pid == 0 {
            // SAFETY: waitpid confirmed a live adopted child in this group.
            unsafe { libc::kill(group, libc::SIGKILL) };
            thread::sleep(Duration::from_millis(10));
        }
    }
    eprintln!(
        "timed out reaping the process group for master {}",
        child.id()
    );
}
