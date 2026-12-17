//! Operating-system event and IPC primitives.
//!
//! Linux uses epoll and Unix sockets. Windows uses kernel objects, local
//! message pipes and Winsock.

#[cfg(target_os = "linux")]
mod linux;

#[cfg(target_os = "linux")]
pub use linux::*;

#[cfg(windows)]
pub(crate) mod windows;
