use std::{collections::BTreeSet, fs, path::PathBuf};

// Read actual inherited descriptors, not the configuration a process is meant
// to use; this also catches leaked handles when no log was emitted.
pub fn open_fd_paths(pid: i32) -> Vec<PathBuf> {
    fs::read_dir(format!("/proc/{pid}/fd"))
        .unwrap()
        .filter_map(|entry| fs::read_link(entry.ok()?.path()).ok())
        .collect()
}

pub fn unix_socket_inodes(pid: i32, socket_type: &str) -> Vec<u64> {
    // /proc/net/unix covers the network namespace, so intersect the requested type
    // entries with this process's actual fd targets. Shared TCP listeners and
    // accepted business connections must not count as peer control descriptors.
    // Keep one entry per FD, including duplicate references to the same inode.
    // Abstract socket names may contain arbitrary bytes (including newlines).
    // Only the fixed ASCII type/inode columns matter, never the pathname.
    let unix = fs::read(format!("/proc/{pid}/net/unix")).unwrap();
    let matching: BTreeSet<u64> = unix
        .split(|byte| *byte == b'\n')
        .skip(1)
        .filter_map(|line| {
            let mut fields = line
                .split(|byte| byte.is_ascii_whitespace())
                .filter(|field| !field.is_empty());
            if fields.nth(4)? != socket_type.as_bytes() {
                return None;
            }
            std::str::from_utf8(fields.nth(1)?).ok()?.parse().ok()
        })
        .collect();
    open_fd_paths(pid)
        .iter()
        .filter_map(|path| {
            path.to_str()?
                .strip_prefix("socket:[")?
                .strip_suffix(']')?
                .parse::<u64>()
                .ok()
        })
        .filter(|inode| matching.contains(inode))
        .collect()
}
