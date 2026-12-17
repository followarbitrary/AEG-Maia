//! NT handle-relative lookup, one component per open. Concatenating a checked
//! path and reopening it would allow an ancestor to be replaced between checks.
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

fn validate(file: &File, directory: bool) -> io::Result<()> {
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
    if info.dwFileAttributes & (FILE_ATTRIBUTE_REPARSE_POINT | FILE_ATTRIBUTE_HIDDEN) != 0
        || (info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY != 0) != directory
        || (!directory && info.nNumberOfLinks != 1)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid static file or directory",
        ));
    }
    Ok(())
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
fn matches_name(file: &File, name: &str) -> bool {
    let mut path = vec![0u16; 512];
    for _ in 0..2 {
        // SAFETY: Windows writes at most path.len() UTF-16 units.
        let n = unsafe {
            GetFinalPathNameByHandleW(
                file.as_raw_handle(),
                path.as_mut_ptr(),
                path.len() as _,
                VOLUME_NAME_NONE,
            )
        } as usize;
        if n == 0 || n > 32768 {
            return false;
        }
        if n < path.len() {
            let leaf = path[..n]
                .rsplit(|&c| c == b'\\' as u16)
                .next()
                .unwrap_or_default();
            return String::from_utf16(leaf).is_ok_and(|actual| actual.eq_ignore_ascii_case(name));
        }
        path.resize(n, 0);
    }
    false
}

pub(super) fn open_at(parent: &File, part: &CStr, directory: bool) -> Option<File> {
    // The shared decoder already rejected both separators and dot prefixes.
    // In particular reject alternate streams and trailing DOS-normalized text.
    let part = part.to_str().ok()?;
    if part.contains([':', '*', '<', '>', '"', '|']) || part.ends_with([' ', '.']) {
        return None;
    }
    let mut wide: Vec<u16> = part.encode_utf16().collect();
    let len = u16::try_from(size_of_val(wide.as_slice())).ok()?;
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
    validate(&file, directory).ok()?;
    matches_name(&file, part).then_some(file)
}
