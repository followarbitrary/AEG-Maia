//! Operating-system event and IPC primitives.
//!
//! The runtime is Linux-first. Unsupported-platform errors belong to the public
//! runtime entry points rather than emulated process or descriptor primitives.

#[cfg(target_os = "linux")]
mod linux;

#[cfg(target_os = "linux")]
pub use linux::*;
