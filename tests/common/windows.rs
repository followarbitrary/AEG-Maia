//! Windows controls shared by the standalone process probes.

use aeg_maia::process::{Control, control};
use std::io;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::path::Path;
use std::process::Child;
use windows_sys::Win32::System::Threading::{OpenProcess, PROCESS_TERMINATE, TerminateProcess};

pub(crate) fn command(directory: &Path, action: Control, supervisor: &Child) {
    let pid = control(&directory.join("aeg-maia.pid"), action).unwrap();
    assert_eq!(pid as u32, supervisor.id());
}

pub(crate) fn crash_worker(pid: i32) {
    // SAFETY: the worker process is owned by this fixture.
    let process = unsafe { OpenProcess(PROCESS_TERMINATE, 0, pid as u32) };
    assert!(!process.is_null(), "{}", io::Error::last_os_error());
    // SAFETY: OpenProcess returned a new valid handle.
    let process = unsafe { OwnedHandle::from_raw_handle(process) };
    // SAFETY: the above handle has termination rights.
    assert_ne!(unsafe { TerminateProcess(process.as_raw_handle(), 42) }, 0);
}

pub(crate) fn cleanup(supervisor: &mut Child) {
    if supervisor.try_wait().ok().flatten().is_none() {
        // The supervisor owns its Windows job. Reaping it closes that job
        // on unwind even when the scenario fails.
        let _ = supervisor.kill();
        let _ = supervisor.wait();
    }
}
