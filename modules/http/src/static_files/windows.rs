//! NT handle-relative lookup, one component per open. Concatenating a checked
//! path and reopening it would allow an ancestor to be replaced between checks.
use super::FileInfo;
use std::ffi::CStr;
use std::fs::File;
use std::io;
use std::os::windows::{
    fs::OpenOptionsExt,
    io::{AsRawHandle, FromRawHandle},
};
use std::path::Path;
use std::ptr;
use windows_sys::{
    Wdk::{
        Foundation::OBJECT_ATTRIBUTES,
        Storage::FileSystem::{
            FILE_DIRECTORY_FILE, FILE_NON_DIRECTORY_FILE, FILE_OPEN, FILE_OPEN_REPARSE_POINT,
            FILE_SYNCHRONOUS_IO_NONALERT, NtCreateFile,
        },
    },
    Win32::{
        Foundation::{OBJ_CASE_INSENSITIVE, OBJ_DONT_REPARSE, UNICODE_STRING},
        Storage::FileSystem::{
            BY_HANDLE_FILE_INFORMATION, FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_HIDDEN,
            FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
            FILE_GENERIC_READ, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE,
            FILE_TYPE_DISK, GetFileInformationByHandle, GetFileType, GetFinalPathNameByHandleW,
            VOLUME_NAME_NONE,
        },
        System::IO::IO_STATUS_BLOCK,
    },
};

fn validate(file: &File, directory: bool) -> io::Result<FileInfo> {
    let mut info = BY_HANDLE_FILE_INFORMATION::default();
    // SAFETY: the file and writable metadata outlive these synchronous queries.
    unsafe {
        if GetFileType(file.as_raw_handle()) != FILE_TYPE_DISK {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        if GetFileInformationByHandle(file.as_raw_handle(), &mut info) == 0 {
            return Err(io::Error::last_os_error());
        }
    }
    let length = checked_length(&info, directory)?;
    if directory {
        return Ok(FileInfo::default());
    }
    let ticks = |time: windows_sys::Win32::Foundation::FILETIME| {
        (u64::from(time.dwHighDateTime) << 32) | u64::from(time.dwLowDateTime)
    };
    let modified = ticks(info.ftLastWriteTime);
    // FILETIME counts 100 ns intervals since 1601-01-01 UTC.
    let seconds = (modified / 10_000_000) as i64 - 11_644_473_600;
    Ok(FileInfo::new(
        length,
        seconds,
        ((modified % 10_000_000) * 100) as i64,
        &[
            u64::from(info.dwVolumeSerialNumber),
            (u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow),
            modified,
            ticks(info.ftCreationTime),
        ],
    ))
}

// Use the size from the same handle query as the link and attribute checks.
fn checked_length(info: &BY_HANDLE_FILE_INFORMATION, directory: bool) -> io::Result<u64> {
    if info.dwFileAttributes & (FILE_ATTRIBUTE_REPARSE_POINT | FILE_ATTRIBUTE_HIDDEN) != 0
        || (info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY != 0) != directory
        || (!directory && info.nNumberOfLinks != 1)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid static file or directory",
        ));
    }
    Ok((u64::from(info.nFileSizeHigh) << 32) | u64::from(info.nFileSizeLow))
}

pub(super) fn open_root(path: &Path) -> io::Result<File> {
    let root = File::options()
        .read(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path.components().as_path())?;
    validate(&root, true)?;
    Ok(root)
}

// A DOS short name can alias a dot-prefixed file. Check the normalized
// basename of the open handle so an alias cannot circumvent component checks
// or select a different content type. No path returned here is reopened.
fn matches_name(file: &File, name: &[u16]) -> bool {
    let query = |path: &mut [u16]| {
        // SAFETY: Windows writes at most path.len() UTF-16 units.
        unsafe {
            GetFinalPathNameByHandleW(
                file.as_raw_handle(),
                path.as_mut_ptr(),
                path.len() as _,
                VOLUME_NAME_NONE,
            ) as usize
        }
    };
    let mut short = [0u16; 512];
    let mut long;
    let mut path = short.as_mut_slice();
    let mut n = query(path);
    if n >= path.len() {
        // Insufficient space reports the required length including the NUL.
        if n > 32768 {
            return false;
        }
        long = vec![0; n];
        path = &mut long;
        n = query(path);
    }
    if n == 0 || n >= path.len() {
        return false;
    }
    let leaf = path[..n]
        .rsplit(|&c| c == b'\\' as u16)
        .next()
        .unwrap_or_default();
    same_name(leaf, name)
}

fn same_name(actual: &[u16], expected: &[u16]) -> bool {
    // The requested name came from valid UTF-8. Exact non-ASCII code units
    // preserve its spelling and exclude unpaired surrogates in the result.
    actual.len() == expected.len()
        && actual.iter().zip(expected).all(|(&a, &b)| {
            a == b || (a < 128 && b < 128 && (a as u8).eq_ignore_ascii_case(&(b as u8)))
        })
}

pub(super) fn open_at(parent: &File, part: &CStr, directory: bool) -> Option<(File, FileInfo)> {
    // The shared decoder already rejected both separators and dot prefixes.
    // In particular reject alternate streams and trailing DOS-normalized text.
    let part = part.to_str().ok()?;
    if part.contains([':', '*', '<', '>', '"', '|']) || part.ends_with([' ', '.']) {
        return None;
    }
    // UTF-8 bytes bound the number of UTF-16 units, including surrogate pairs.
    let mut short = [0u16; 256];
    let mut long;
    let wide = if part.len() <= short.len() {
        let mut count = 0;
        for unit in part.encode_utf16() {
            short[count] = unit;
            count += 1;
        }
        &mut short[..count]
    } else {
        long = part.encode_utf16().collect::<Vec<_>>();
        long.as_mut_slice()
    };
    let len = u16::try_from(size_of_val(wide)).ok()?;
    let name = UNICODE_STRING {
        Length: len,
        MaximumLength: len,
        Buffer: wide.as_mut_ptr(),
    };
    let attrs = OBJECT_ATTRIBUTES {
        Length: size_of::<OBJECT_ATTRIBUTES>() as _,
        RootDirectory: parent.as_raw_handle(),
        ObjectName: &name,
        Attributes: OBJ_CASE_INSENSITIVE | OBJ_DONT_REPARSE,
        ..Default::default()
    };
    let kind = if directory {
        FILE_DIRECTORY_FILE
    } else {
        FILE_NON_DIRECTORY_FILE
    };
    let mut handle = ptr::null_mut();
    let mut iosb = IO_STATUS_BLOCK::default();
    // SAFETY: attrs names one validated component under a live directory
    // handle. All argument buffers stay live for the synchronous open.
    let status = unsafe {
        NtCreateFile(
            &mut handle,
            FILE_GENERIC_READ,
            &attrs,
            &mut iosb,
            ptr::null(),
            0,
            FILE_SHARE_DELETE | FILE_SHARE_READ | FILE_SHARE_WRITE,
            FILE_OPEN,
            FILE_OPEN_REPARSE_POINT | FILE_SYNCHRONOUS_IO_NONALERT | kind,
            ptr::null(),
            0,
        )
    };
    if status < 0 {
        return None;
    }
    // SAFETY: a successful NtCreateFile transfers sole handle ownership.
    let file = unsafe { File::from_raw_handle(handle) };
    let info = validate(&file, directory).ok()?;
    matches_name(&file, wide).then_some((file, info))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checked_length_keeps_both_size_words_and_rejects_hard_links() {
        let mut info = BY_HANDLE_FILE_INFORMATION {
            nNumberOfLinks: 1,
            nFileSizeHigh: 1,
            nFileSizeLow: 17,
            ..Default::default()
        };
        assert_eq!(checked_length(&info, false).unwrap(), (1u64 << 32) + 17);
        info.nNumberOfLinks = 2;
        assert!(checked_length(&info, false).is_err());
    }

    #[test]
    fn normalized_names_allow_only_ascii_case_differences() {
        let wide = |s: &str| s.encode_utf16().collect::<Vec<_>>();
        let expected = wide("É雪🌲.txt");
        assert!(same_name(&wide("É雪🌲.TXT"), &expected));
        assert!(!same_name(&wide("é雪🌲.txt"), &expected));
        assert!(!same_name(&wide("É雪🌲.txt."), &expected));
        assert!(!same_name(&[0xd841], &wide("A")));
        assert!(!same_name(&[0x0141], &wide("a")));
    }
}
