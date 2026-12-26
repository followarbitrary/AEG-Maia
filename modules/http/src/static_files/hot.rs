//! A recent complete read or send is a scheduling hint only. Never reuse a
//! descriptor, response or authorization result across requests.
use super::{BLOCK, Opened, component, content_type, decode_component};
use std::ffi::CStr;
use std::fs::{File, Metadata};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::fs::MetadataExt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const SLOTS: usize = 64;
pub(super) const MAX_AGE: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, PartialEq)]
struct Identity {
    device: u64,
    inode: u64,
    length: u64,
    changed: (i64, i64),
    modified: (i64, i64),
}

impl Identity {
    fn from_meta(m: &Metadata) -> Option<Self> {
        (m.is_file() && m.nlink() == 1 && (1..=BLOCK as u64).contains(&m.len())).then(|| Self {
            device: m.dev(),
            inode: m.ino(),
            length: m.len(),
            changed: (m.ctime(), m.ctime_nsec()),
            modified: (m.mtime(), m.mtime_nsec()),
        })
    }
}

#[derive(Clone, Copy, PartialEq)]
struct Entry {
    key: u64,
    id: Identity,
    at: Instant,
}

pub(super) struct Recent(Mutex<[Option<Entry>; SLOTS]>);
impl Default for Recent {
    fn default() -> Self {
        Self(Mutex::new([None; SLOTS]))
    }
}

#[derive(Clone)]
pub(super) struct Candidate {
    recent: Arc<Recent>,
    key: u64,
}

pub(super) struct Warm {
    pub(super) at: Instant,
    // Retain the identity only on a possible refresh, not on every response.
    refresh: Option<Box<(Candidate, Entry)>>,
}

impl Warm {
    // A complete in-turn send also touched the entire file. Renew only the
    // very same observation, never a replacement or an expired hint.
    pub(super) fn complete(&mut self) {
        let Some(refresh) = self.refresh.take() else {
            return;
        };
        let (candidate, observed) = *refresh;
        let Ok(mut entries) = candidate.recent.0.try_lock() else {
            return;
        };
        let slot = &mut entries[candidate.index()];
        let now = Instant::now();
        if *slot == Some(observed) && now.duration_since(observed.at) < MAX_AGE {
            *slot = Some(Entry {
                at: now,
                ..observed
            });
        }
    }
}

impl Candidate {
    pub(super) fn new(recent: &Arc<Recent>, root: &File, path: &str) -> Self {
        let mut h = DefaultHasher::new();
        root.as_raw_fd().hash(&mut h);
        path.hash(&mut h);
        Self {
            recent: recent.clone(),
            key: h.finish(),
        }
    }

    fn index(&self) -> usize {
        self.key as usize % SLOTS
    }

    // Called only on the file pool, after reading the entire small file.
    pub(super) fn record(&self, file: &File, bytes: usize) {
        let Some(id) = file.metadata().ok().and_then(|m| Identity::from_meta(&m)) else {
            return;
        };
        if id.length != bytes as u64 {
            return;
        }
        if let Ok(mut entries) = self.recent.0.try_lock() {
            entries[self.index()] = Some(Entry {
                key: self.key,
                id,
                at: Instant::now(),
            });
        }
    }

    pub(super) fn lookup(&self, root: &File, path: &str) -> Option<(Opened, Warm)> {
        let entry = self.recent.0.try_lock().ok()?[self.index()]?;
        let age = entry.at.elapsed();
        if entry.key != self.key || age >= MAX_AGE {
            return None;
        }
        let mut parts = path.strip_prefix('/')?.split('/');
        let leaf = parts.next_back()?;
        let leaf = if leaf.is_empty() { "index.html" } else { leaf };
        let mut parent = None;
        // Bound synchronous metadata work even on a very deep hot path.
        for (i, p) in parts.enumerate() {
            if i >= 7 {
                return None;
            }
            parent = Some(with_component(p, |name| {
                cached_open(parent.as_ref().unwrap_or(root), name, true)
            })?);
        }
        let (file, mime) = with_component(leaf, |name| {
            let file = cached_open(parent.as_ref().unwrap_or(root), name, false)?;
            Some((file, content_type(name)))
        })?;
        let meta = file.metadata().ok()?;
        let id = Identity::from_meta(&meta)?;
        if id != entry.id {
            return None;
        }
        let warm = Warm {
            at: entry.at,
            refresh: (age >= MAX_AGE / 2).then(|| Box::new((self.clone(), entry))),
        };
        Some(((file, super::FileInfo::from_meta(&meta), mime), warm))
    }
}

// A decoded component is never longer than its input. Use the same byte
// checks as the pool and keep long escaped names on the original path.
fn with_component<T>(part: &str, use_name: impl FnOnce(&CStr) -> Option<T>) -> Option<T> {
    let mut bytes = [0; 256];
    if part.len() >= bytes.len() {
        return use_name(&component(part)?);
    }
    let mut n = 0;
    decode_component(part, |byte| {
        bytes[n] = byte;
        n += 1;
    })?;
    use_name(CStr::from_bytes_with_nul(&bytes[..=n]).ok()?)
}

// Probe once per root. Disallow crossing into other mounts on the
// synchronous path. The normal file pool handles all other filesystems.
pub(super) fn supported(root: &File) -> bool {
    let mut fs = std::mem::MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: the descriptor is pinned and fs has room for the entire result.
    if unsafe { libc::fstatfs(root.as_raw_fd(), fs.as_mut_ptr()) } != 0 {
        return false;
    }
    // SAFETY: fstatfs initialized fs on success.
    let kind = unsafe { fs.assume_init() }.f_type;
    [
        libc::EXT4_SUPER_MAGIC,
        libc::XFS_SUPER_MAGIC,
        libc::BTRFS_SUPER_MAGIC,
        libc::TMPFS_MAGIC,
    ]
    .contains(&(kind as _))
        && cached_open(root, c".", true).is_some()
}

// Cached resolution concerns path components only. A page can still be
// evicted between a successful pool read and the worker's sendfile call.
fn cached_open(parent: &File, name: &std::ffi::CStr, directory: bool) -> Option<File> {
    // SAFETY: all fields of Linux open_how have valid zero defaults.
    let mut how = unsafe { std::mem::zeroed::<libc::open_how>() };
    how.flags = super::open_flags(directory) as u64;
    how.resolve = libc::RESOLVE_CACHED
        | libc::RESOLVE_BENEATH
        | libc::RESOLVE_NO_SYMLINKS
        | libc::RESOLVE_NO_XDEV;
    // SAFETY: both arguments are live, the name is NUL terminated and
    // openat2 copies the specified open_how synchronously.
    let fd = unsafe {
        libc::syscall(
            libc::SYS_openat2,
            parent.as_raw_fd(),
            name.as_ptr(),
            &how,
            std::mem::size_of_val(&how),
        )
    };
    if fd < 0 {
        return None;
    }
    // SAFETY: the successful call transferred ownership of a new descriptor.
    Some(unsafe { File::from_raw_fd(fd as _) })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::symlink;

    #[test]
    fn hot_names_match_pool_decoding_on_both_sides_of_the_stack_limit() {
        for part in [
            "index.html",
            "a%20b.txt",
            "%e9%9b%aa",
            "x%2Ey",
            "",
            ".hidden",
            "%2ehidden",
            "%00",
            "%2f",
            "%5C",
            "%3f",
            "%23",
            "%25",
            "%a",
            "%zz",
            &"x".repeat(255),
            &"x".repeat(256),
            &"%20".repeat(100),
        ] {
            assert_eq!(
                with_component(part, |c| Some(c.to_owned())),
                component(part)
            );
        }
    }

    #[test]
    fn warm_hint_never_replaces_an_open_or_authorizes_a_new_target() {
        let dir = std::env::temp_dir().join(format!("maia-hot-{}", std::process::id()));
        fs::create_dir_all(dir.join("nested")).unwrap();
        let root = File::open(&dir).unwrap();
        let name = dir.join("nested/index.html");
        fs::write(&name, b"one").unwrap();
        let recent = Arc::new(Recent::default());
        let hint = Candidate::new(&recent, &root, "/nested/");
        let file = File::open(&name).unwrap();
        let path = "/nested/";
        assert!(hint.lookup(&root, path).is_none());
        hint.record(&file, 3);
        if supported(&root) {
            let ((opened, info, mime), _) = hint.lookup(&root, path).unwrap();
            assert_eq!((info.length, mime), (3, "text/html; charset=utf-8"));
            assert_eq!(
                opened.metadata().unwrap().ino(),
                file.metadata().unwrap().ino()
            );
            let index = hint.index();
            recent.0.lock().unwrap()[index].as_mut().unwrap().at -= MAX_AGE / 2;
            let read_at = || recent.0.lock().unwrap()[index].unwrap().at;
            let before = read_at();
            let (_, mut first) = hint.lookup(&root, path).unwrap();
            let (_, mut stale) = hint.lookup(&root, path).unwrap();
            assert_eq!(read_at(), before, "lookup alone must not refresh");
            first.complete();
            let refreshed = read_at();
            assert!(refreshed > before);
            stale.complete();
            assert_eq!(read_at(), refreshed, "ignore a superseded observation");
            recent.0.lock().unwrap()[index].as_mut().unwrap().at -= MAX_AGE / 2;
            let (_, mut replaced) = hint.lookup(&root, path).unwrap();
            recent.0.lock().unwrap()[index].as_mut().unwrap().id.inode ^= 1;
            let changed_at = read_at();
            replaced.complete();
            assert_eq!(read_at(), changed_at);
            assert!(hint.lookup(&root, path).is_none());
            hint.record(&file, 3);
        }
        recent.0.lock().unwrap()[hint.index()].as_mut().unwrap().at -= MAX_AGE;
        assert!(hint.lookup(&root, path).is_none());
        fs::hard_link(&name, dir.join("alias")).unwrap();
        hint.record(&file, 3);
        assert!(hint.lookup(&root, path).is_none());
        fs::remove_file(dir.join("alias")).unwrap();
        hint.record(&file, 3);
        fs::rename(&name, dir.join("moved")).unwrap();
        symlink("../moved", &name).unwrap();
        assert!(hint.lookup(&root, path).is_none());
        fs::remove_file(&name).unwrap();
        fs::write(&name, b"two").unwrap();
        assert!(hint.lookup(&root, path).is_none());
        fs::remove_dir_all(&dir).unwrap();
    }
}
