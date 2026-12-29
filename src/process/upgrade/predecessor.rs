//! Track the old Linux master through drain without keeping an extra fd open.

pub(in crate::process::master) struct Predecessor {
    pid: i32,
    started: Option<u64>,
}

impl Predecessor {
    pub(super) fn new(pid: i32) -> Self {
        // Capture identity while the authenticated upgrade session is live,
        // before the other process can finish the exchange and exit.
        Self {
            pid,
            started: process_stat(pid).map(|(_, start)| start),
        }
    }

    pub(in crate::process::master) fn is_alive(&self) -> bool {
        match process_stat(self.pid) {
            Some((state, start)) => {
                !matches!(state, b'Z' | b'X' | b'x')
                    && self.started.is_none_or(|original| original == start)
            }
            // Preserve the conservative check when procfs is unavailable.
            None => crate::process::is_alive(self.pid),
        }
    }
}

fn process_stat(pid: i32) -> Option<(u8, u64)> {
    let stat = std::fs::read(format!("/proc/{pid}/stat")).ok()?;
    parse_stat(&stat)
}

fn parse_stat(stat: &[u8]) -> Option<(u8, u64)> {
    // Field 2 (comm) can contain spaces, ')' and non-UTF-8 bytes. Fields
    // after its closing ')' are ASCII. State is field 3 and starttime is 22.
    let end = stat.iter().rposition(|&b| b == b')')?;
    let mut fields = std::str::from_utf8(&stat[end + 1..])
        .ok()?
        .split_ascii_whitespace();
    let state = *fields.next()?.as_bytes().first()?;
    Some((state, fields.nth(18)?.parse().ok()?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn process_name_cannot_shift_stat_fields() {
        let stat = b"22 (app) \xff) Z 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 987654 23";
        assert_eq!(parse_stat(stat), Some((b'Z', 987654)));
        assert_eq!(parse_stat(b"22 (app) Z 1 2"), None);
    }

    #[test]
    fn a_reused_pid_does_not_delay_rotation() {
        let mut predecessor = Predecessor::new(std::process::id() as i32);
        assert!(predecessor.is_alive());
        predecessor.started = Some(u64::MAX);
        assert!(!predecessor.is_alive());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn an_unreaped_predecessor_does_not_delay_rotation() {
        // SAFETY: the forked child calls only _exit, with no test harness,
        // allocator or inherited Rust destructors.
        let pid = unsafe { libc::fork() };
        assert!(pid >= 0);
        if pid == 0 {
            unsafe { libc::_exit(0) };
        }
        let predecessor = Predecessor::new(pid);
        // SAFETY: observe our own child's exit without reaping it. The PID
        // stays occupied until waitpid, just like a slow service supervisor.
        unsafe {
            let mut info = std::mem::zeroed();
            assert_eq!(
                libc::waitid(
                    libc::P_PID,
                    pid as _,
                    &mut info,
                    libc::WEXITED | libc::WNOWAIT
                ),
                0
            );
            let occupied = crate::process::is_alive(pid);
            let alive = predecessor.is_alive();
            assert_eq!(libc::waitpid(pid, std::ptr::null_mut(), 0), pid);
            assert!(occupied);
            assert!(!alive);
        }
    }
}
