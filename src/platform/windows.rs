//! Local supervision primitives. Control and UDP registry pipes are separate
//! from each other and from peer mailboxes. Handles here are non-inheritable.
pub(crate) mod relay;
use crate::ipc::{MAX_FRAME_SIZE, Packet};
use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    io,
    os::windows::io::{
        AsRawHandle, AsRawSocket, FromRawHandle, FromRawSocket, OwnedHandle, OwnedSocket,
    },
    process::Child,
    ptr::{null, null_mut},
};
use windows_sys::Win32::{
    Foundation::*,
    Networking::WinSock::*,
    Security::Cryptography::{BCRYPT_USE_SYSTEM_PREFERRED_RNG, BCryptGenRandom},
    Storage::FileSystem::*,
    System::{JobObjects::*, Pipes::*},
};

pub(crate) type FileId = (u32, u32, u32);

pub(crate) fn file_id(file: &std::fs::File) -> io::Result<FileId> {
    let mut info = BY_HANDLE_FILE_INFORMATION::default();
    // SAFETY: a live file and a writable, correctly sized result.
    if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok((
        info.dwVolumeSerialNumber,
        info.nFileIndexHigh,
        info.nFileIndexLow,
    ))
}

pub(crate) struct Namespace(pub String);
impl Namespace {
    pub fn new() -> io::Result<Self> {
        let mut random = [0u8; 16];
        // SAFETY: a system-selected RNG fills this fixed, writable buffer.
        if unsafe {
            BCryptGenRandom(
                null_mut(),
                random.as_mut_ptr(),
                16,
                BCRYPT_USE_SYSTEM_PREFERRED_RNG,
            )
        } != 0
        {
            return Err(io::Error::other("cannot initialize worker namespace"));
        }
        Ok(Self(format!("{:032x}", u128::from_le_bytes(random))))
    }
}

/// Paths used for PID files and log sinks must resolve identically in all
/// processes. Never let a drive-relative name discard a configured directory.
pub(crate) fn validate_file_path(path: &std::path::Path, field: &str) -> Result<(), String> {
    use std::path::{Component, Prefix};
    let first = path.components().next();
    if !path.is_absolute() && (path.has_root() || matches!(first, Some(Component::Prefix(_)))) {
        return Err(format!("ambiguous Windows {field} path {path:?}"));
    }
    if let Some(Component::Prefix(prefix)) = first {
        // A generic verbatim prefix can address PIPE or GLOBALROOT. Only
        // accept filesystem roots, including volume GUID paths.
        let device = match prefix.kind() {
            Prefix::DeviceNS(_) => true,
            Prefix::Verbatim(name) => {
                let name = name.as_encoded_bytes();
                !name
                    .get(..7)
                    .is_some_and(|p| p.eq_ignore_ascii_case(b"Volume{"))
                    || !name.ends_with(b"}")
            }
            Prefix::UNC(_, share) | Prefix::VerbatimUNC(_, share) => {
                share.eq_ignore_ascii_case("pipe") || share.eq_ignore_ascii_case("mailslot")
            }
            Prefix::Disk(_) | Prefix::VerbatimDisk(_) => false,
        };
        if device {
            return Err(format!("{field} path must not name a device: {path:?}"));
        }
    }
    for part in path.components() {
        let Component::Normal(name) = part else {
            continue;
        };
        // A colon outside the drive prefix selects an alternate data stream.
        if name.as_encoded_bytes().contains(&b':') {
            return Err(format!(
                "{field} path cannot select a file stream: {path:?}"
            ));
        }
        // DOS device aliases also match with a file extension (e.g. NUL.log).
        if name.to_str().is_some_and(is_dos_device) {
            return Err(format!("{field} path must not name a device: {path:?}"));
        }
    }
    Ok(())
}

fn is_dos_device(name: &str) -> bool {
    let stem = name
        .split('.')
        .next()
        .unwrap_or_default()
        .trim_end_matches(' ');
    if !matches!(stem.len(), 3..=7) {
        return false;
    }
    let upper = stem.to_ascii_uppercase();
    match upper.as_str() {
        "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$" => true,
        _ => upper
            .strip_prefix("COM")
            .or_else(|| upper.strip_prefix("LPT"))
            .is_some_and(|port| {
                matches!(port.as_bytes(), [b'1'..=b'9']) || matches!(port, "¹" | "²" | "³")
            }),
    }
}

pub(crate) fn wide(s: &str) -> Vec<u16> {
    s.encode_utf16().chain([0]).collect()
}

/// # Safety
/// A successful result must transfer unique ownership of a CloseHandle handle.
pub(crate) unsafe fn owned(raw: HANDLE) -> io::Result<OwnedHandle> {
    if raw.is_null() || raw == INVALID_HANDLE_VALUE {
        Err(io::Error::last_os_error())
    } else {
        // SAFETY: all callers transfer a fresh kernel handle.
        Ok(unsafe { OwnedHandle::from_raw_handle(raw) })
    }
}

/// Copy only from a verified peer. Never take ownership of a numerical handle
/// supplied on a pipe in our own process.
pub(crate) fn duplicate_handle(peer: &OwnedHandle, handle: usize) -> io::Result<OwnedHandle> {
    let mut raw = null_mut();
    // SAFETY: the process handle stays live. Success returns a new, private handle.
    unsafe {
        if DuplicateHandle(
            peer.as_raw_handle(),
            handle as HANDLE,
            windows_sys::Win32::System::Threading::GetCurrentProcess(),
            &mut raw,
            0,
            0,
            DUPLICATE_SAME_ACCESS,
        ) == 0
        {
            return Err(io::Error::last_os_error());
        }
        owned(raw)
    }
}

/// Last handle closes on master death, including TerminateProcess. No worker
/// receives any listener or configuration before this assignment succeeds.
pub(crate) struct Job(OwnedHandle);
impl Job {
    pub fn new() -> io::Result<Self> {
        // SAFETY: unnamed job, noninheritable handle, fully initialized limits.
        unsafe {
            let handle = owned(CreateJobObjectW(null(), null()))?;
            let mut info = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
            info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            if SetInformationJobObject(
                handle.as_raw_handle(),
                JobObjectExtendedLimitInformation,
                std::ptr::from_ref(&info).cast(),
                size_of_val(&info) as u32,
            ) == 0
            {
                return Err(io::Error::last_os_error());
            }
            Ok(Self(handle))
        }
    }

    pub fn assign(&self, child: &Child) -> io::Result<()> {
        // SAFETY: both handles are live throughout this call.
        if unsafe { AssignProcessToJobObject(self.0.as_raw_handle(), child.as_raw_handle()) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
}

pub(crate) struct Received<T> {
    pub message: T,
}

pub(crate) struct Channel {
    pipe: OwnedHandle,
    child: Option<Child>,
    verified: Cell<bool>,
    // Boot records must precede the first Init frame, including on retries.
    bootstrap: RefCell<VecDeque<Vec<u8>>>,
}

fn pipe_name(token: &str) -> Vec<u16> {
    wide(&format!(r"\\.\pipe\aeg-maia-control-{token}"))
}

impl Channel {
    pub fn listen(token: &str) -> io::Result<Self> {
        Self::listen_sized(token, MAX_FRAME_SIZE as u32, MAX_FRAME_SIZE as u32)
    }

    fn listen_sized(token: &str, output_bytes: u32, input_bytes: u32) -> io::Result<Self> {
        let name = pipe_name(token);
        // SAFETY: the name is terminated, both message buffers fit a whole frame.
        let pipe = unsafe {
            owned(CreateNamedPipeW(
                name.as_ptr(),
                PIPE_ACCESS_DUPLEX | FILE_FLAG_FIRST_PIPE_INSTANCE,
                PIPE_TYPE_MESSAGE
                    | PIPE_READMODE_MESSAGE
                    | PIPE_NOWAIT
                    | PIPE_REJECT_REMOTE_CLIENTS,
                1,
                output_bytes,
                input_bytes,
                0,
                null(),
            ))
        }?;
        Ok(Self {
            pipe,
            child: None,
            verified: Cell::new(false),
            bootstrap: RefCell::default(),
        })
    }

    pub fn attach(&mut self, child: Child, bootstrap: VecDeque<Vec<u8>>) {
        self.child = Some(child);
        *self.bootstrap.get_mut() = bootstrap;
    }

    pub fn connect(token: &str, expected_pid: u32) -> io::Result<Self> {
        let name = pipe_name(token);
        // SAFETY: synchronous local pipe. Anonymous impersonation level.
        let pipe = unsafe {
            owned(CreateFileW(
                name.as_ptr(),
                GENERIC_READ | GENERIC_WRITE,
                0,
                null(),
                OPEN_EXISTING,
                SECURITY_SQOS_PRESENT,
                null_mut(),
            ))
        }?;
        let mut pid = 0;
        let mode = PIPE_READMODE_MESSAGE | PIPE_NOWAIT;
        // SAFETY: pipe is owned and the mode and output pointer remain live.
        unsafe {
            if GetNamedPipeServerProcessId(pipe.as_raw_handle(), &mut pid) == 0
                || SetNamedPipeHandleState(pipe.as_raw_handle(), &mode, null(), null()) == 0
            {
                return Err(io::Error::last_os_error());
            }
        }
        if pid != expected_pid {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        Ok(Self {
            pipe,
            child: None,
            verified: Cell::new(true),
            bootstrap: RefCell::default(),
        })
    }

    fn connected(&self) -> io::Result<bool> {
        if self.verified.get() {
            return Ok(true);
        }
        let child = self.child.as_ref().ok_or(io::ErrorKind::NotConnected)?;
        self.verify_client(child.id())
    }

    fn verify_client(&self, expected_pid: u32) -> io::Result<bool> {
        let Some(pid) = self.client_pid()? else {
            return Ok(false);
        };
        if pid != expected_pid {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        self.verified.set(true);
        Ok(true)
    }

    /// Called once on a fresh secondary pipe, before any socket duplication.
    /// The listener has no Child of its own. The client already verified the
    /// server in connect(), but must also check the supplied duplication PID.
    pub(crate) fn verify_registry_peer(&self, expected_pid: u32) -> io::Result<bool> {
        if !self.verified.get() {
            return self.verify_client(expected_pid);
        }
        let mut pid = 0;
        // SAFETY: the connected client owns the pipe and pid is writable.
        if unsafe { GetNamedPipeServerProcessId(self.pipe.as_raw_handle(), &mut pid) } == 0 {
            return Err(io::Error::last_os_error());
        }
        if pid != expected_pid {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        Ok(true)
    }

    fn client_pid(&self) -> io::Result<Option<u32>> {
        let mut pid = 0;
        // SAFETY: PIPE_NOWAIT prevents a stalled child from blocking the master.
        let pipe = self.pipe.as_raw_handle();
        if unsafe { ConnectNamedPipe(pipe, null_mut()) } != 0 {
            // With PIPE_NOWAIT, success after a disconnect only puts the
            // instance back into listening mode. No client PID is ready yet.
            return Ok(None);
        }
        let err = io::Error::last_os_error();
        match err.raw_os_error().map(|n| n as u32) {
            Some(ERROR_PIPE_LISTENING) => return Ok(None),
            Some(ERROR_PIPE_CONNECTED) => {}
            _ => return Err(err),
        }
        // SAFETY: on success the kernel supplies the connected client's PID.
        if unsafe { GetNamedPipeClientProcessId(pipe, &mut pid) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Some(pid))
    }

    /// Verify independently launched upgrade and status clients before sending
    /// any messages or transferring sockets.
    pub(crate) fn accept_client<T>(
        &self,
        verify: impl FnOnce(u32) -> io::Result<T>,
    ) -> io::Result<Option<T>> {
        let Some(pid) = self.client_pid()? else {
            return Ok(None);
        };
        let client = verify(pid)?;
        self.verified.set(true);
        Ok(Some(client))
    }

    pub(crate) fn disconnect(&self) {
        self.verified.set(false);
        // SAFETY: the server owns this instance. Discard any unread messages
        // before accepting another client.
        unsafe { DisconnectNamedPipe(self.pipe.as_raw_handle()) };
    }

    fn write(&self, bytes: &[u8]) -> io::Result<()> {
        if bytes.is_empty() || bytes.len() > MAX_FRAME_SIZE {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let mut count = 0;
        // SAFETY: message mode writes all or none; no pointers retained.
        if unsafe {
            WriteFile(
                self.pipe.as_raw_handle(),
                bytes.as_ptr(),
                bytes.len() as u32,
                &mut count,
                null_mut(),
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        match count as usize {
            0 => Err(io::ErrorKind::WouldBlock.into()),
            n if n == bytes.len() => Ok(()),
            _ => Err(io::ErrorKind::WriteZero.into()),
        }
    }

    pub fn send<T: Packet>(&self, message: &T, descriptor: Option<()>) -> io::Result<()> {
        if descriptor.is_some() || message.descriptor_count() != 0 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        self.flush_bootstrap()?;
        self.write(&message.encode()?)
    }

    pub(crate) fn send_control(&self, frame: &crate::ipc::EncodedControl) -> io::Result<()> {
        self.flush_bootstrap()?;
        self.write(frame.bytes())
    }

    pub(crate) fn send_registry(&self, frame: &[u8]) -> io::Result<()> {
        self.flush_bootstrap()?;
        self.write(frame)
    }

    fn flush_bootstrap(&self) -> io::Result<()> {
        if !self.connected()? {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let mut startup = self.bootstrap.borrow_mut();
        while let Some(record) = startup.front() {
            self.write(record)?;
            startup.pop_front();
        }
        Ok(())
    }

    fn read<T>(&self, decode: impl FnOnce(&[u8]) -> io::Result<T>) -> io::Result<Option<T>> {
        if !self.connected()? {
            return Ok(None);
        }
        thread_local! {
            static BUFFER: RefCell<Vec<u8>> = RefCell::new(vec![0;MAX_FRAME_SIZE]);
        }
        BUFFER.with(|buffer| {
            let mut bytes = buffer.borrow_mut();
            let mut count = 0;
            // SAFETY: the whole frame buffer is writable for this synchronous call.
            if unsafe {
                ReadFile(
                    self.pipe.as_raw_handle(),
                    bytes.as_mut_ptr(),
                    bytes.len() as u32,
                    &mut count,
                    null_mut(),
                )
            } == 0
            {
                let err = io::Error::last_os_error();
                return match err.raw_os_error().map(|n| n as u32) {
                    Some(ERROR_NO_DATA) => Ok(None),
                    Some(ERROR_BROKEN_PIPE | ERROR_PIPE_NOT_CONNECTED) => {
                        Err(io::ErrorKind::UnexpectedEof.into())
                    }
                    _ => Err(err),
                };
            }
            if count == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            decode(&bytes[..count as usize]).map(Some)
        })
    }

    pub fn recv<T: Packet>(&self) -> io::Result<Option<Received<T>>> {
        self.read(|bytes| {
            Ok(Received {
                message: T::decode(bytes)?,
            })
        })
    }

    // Probe an established pipe without stealing pending messages from the
    // supervisor if a concurrent commit wins the race against cancellation.
    pub(crate) fn is_idle(&self) -> bool {
        if !self.verified.get() {
            return false;
        }
        let mut available = 0;
        // SAFETY: the pipe is live and nonblocking. Only query the byte count.
        unsafe {
            PeekNamedPipe(
                self.pipe.as_raw_handle(),
                null_mut(),
                0,
                null_mut(),
                &mut available,
                null_mut(),
            ) != 0
                && available == 0
        }
    }

    pub fn initial(&self, deadline: std::time::Instant) -> io::Result<Vec<u8>> {
        loop {
            if let Some(bytes) = self.read(|bytes| Ok(bytes.to_vec()))? {
                return Ok(bytes);
            }
            if std::time::Instant::now() >= deadline {
                return Err(io::ErrorKind::TimedOut.into());
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    pub fn kill(&mut self) {
        if let Some(child) = &mut self.child {
            let _ = child.kill();
        }
    }
    pub fn wait(&mut self) {
        if let Some(child) = &mut self.child {
            let _ = child.wait();
        }
    }
    pub fn exit_status(&mut self) -> Option<i32> {
        self.child.as_mut()?.try_wait().ok()??.code()
    }
}

/// Importing sockets with WSASocketW can be the first network operation in
/// a new worker. Balance our Winsock reference independently of std::net's.
pub(crate) struct Winsock(());

impl Winsock {
    pub fn start() -> io::Result<Self> {
        let mut data = std::mem::MaybeUninit::<WSADATA>::uninit();
        // SAFETY: request Winsock 2.2 with writable storage for the result.
        let result = unsafe { WSAStartup(0x0202, data.as_mut_ptr()) };
        if result != 0 {
            return Err(io::Error::from_raw_os_error(result));
        }
        Ok(Self(()))
    }
}

impl Drop for Winsock {
    fn drop(&mut self) {
        // SAFETY: this guard corresponds to a single successful WSAStartup.
        unsafe { WSACleanup() };
    }
}

fn wsa_error() -> io::Error {
    // SAFETY: read last error immediately on the calling thread.
    io::Error::from_raw_os_error(unsafe { WSAGetLastError() })
}

pub(crate) fn exclusive(socket: &socket2::Socket) -> io::Result<()> {
    let on = 1i32;
    // SAFETY: the option consumes an integer on a live, unbound socket.
    if unsafe {
        setsockopt(
            socket.as_raw_socket() as _,
            SOL_SOCKET,
            SO_EXCLUSIVEADDRUSE,
            std::ptr::from_ref(&on).cast(),
            size_of_val(&on) as i32,
        )
    } != 0
    {
        return Err(wsa_error());
    }
    Ok(())
}

/// Target-specific Winsock records never enter the portable control codec.
/// Only the designated process consumes the records on a local, PID-checked pipe.
pub(crate) fn duplicate(socket: &impl AsRawSocket, pid: u32) -> io::Result<Vec<u8>> {
    let mut info = std::mem::MaybeUninit::<WSAPROTOCOL_INFOW>::zeroed();
    // SAFETY: allocate aligned storage and initialize padding before Winsock writes.
    unsafe {
        if WSADuplicateSocketW(socket.as_raw_socket() as _, pid, info.as_mut_ptr()) != 0 {
            return Err(wsa_error());
        }
        Ok(
            std::slice::from_raw_parts(info.as_ptr().cast::<u8>(), size_of::<WSAPROTOCOL_INFOW>())
                .to_vec(),
        )
    }
}

pub(crate) fn import(bytes: &[u8]) -> io::Result<OwnedSocket> {
    if bytes.len() != size_of::<WSAPROTOCOL_INFOW>() {
        return Err(io::ErrorKind::InvalidData.into());
    }
    // SAFETY: the checked same-ABI record consists entirely of integer fields.
    // WSASocket consumes this process's copy exactly once and returns a new owner.
    unsafe {
        let info = bytes.as_ptr().cast::<WSAPROTOCOL_INFOW>().read_unaligned();
        let socket = WSASocketW(
            FROM_PROTOCOL_INFO,
            FROM_PROTOCOL_INFO,
            FROM_PROTOCOL_INFO,
            &info,
            0,
            WSA_FLAG_OVERLAPPED | WSA_FLAG_NO_HANDLE_INHERIT,
        );
        if socket == INVALID_SOCKET {
            return Err(wsa_error());
        }
        Ok(OwnedSocket::from_raw_socket(socket as _))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ipc::{ControlMessage as Wire, FailureFrame, HEADER_SIZE};

    #[test]
    fn reused_pipe_waits_for_another_client_before_checking_its_pid() {
        let token = Namespace::new().unwrap().0;
        let pid = std::process::id();
        let server = Channel::listen(&token).unwrap();
        let first = Channel::connect(&token, pid).unwrap();
        assert_eq!(server.accept_client(Ok).unwrap(), Some(pid));
        drop(first);
        server.disconnect();

        // The first poll re-arms this instance. A later poll can still be idle.
        assert_eq!(server.accept_client(Ok).unwrap(), None);
        assert_eq!(server.accept_client(Ok).unwrap(), None);
        assert!(!server.verified.get());
        let _second = Channel::connect(&token, pid).unwrap();
        assert_eq!(server.accept_client(Ok).unwrap(), Some(pid));
    }

    #[test]
    fn control_pipe_rejects_mismatched_process_ids_on_both_ends() {
        let wrong = std::process::id() + 1;
        let token = Namespace::new().unwrap().0;
        let server = Channel::listen(&token).unwrap();
        assert!(matches!(
            Channel::connect(&token, wrong), Err(e) if e.kind() == io::ErrorKind::PermissionDenied
        ));
        drop(server);
        let server = Channel::listen(&token).unwrap();
        let _client = Channel::connect(&token, std::process::id()).unwrap();
        assert_eq!(
            server.verify_client(wrong).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        assert!(!server.verified.get());
    }

    #[test]
    fn control_pipe_preserves_bootstrap_fifo_across_full_frame_retries() {
        let token = Namespace::new().unwrap().0;
        let server = Channel::listen(&token).unwrap();
        let client = Channel::connect(&token, std::process::id()).unwrap();
        assert!(server.verify_client(std::process::id()).unwrap());
        assert!(client.recv::<Wire>().unwrap().is_none());
        let frame = Wire::Failed(FailureFrame {
            message: "x".repeat(MAX_FRAME_SIZE - HEADER_SIZE - 4),
        });
        let encoded = frame.encode().unwrap();
        assert_eq!(encoded.len(), MAX_FRAME_SIZE);
        // Each record fills one pipe quota. Retrying must never resend a
        // successful record or publish the Init frame ahead of the bootstrap.
        server
            .bootstrap
            .borrow_mut()
            .extend([vec![1; MAX_FRAME_SIZE], vec![2; MAX_FRAME_SIZE]]);
        for byte in [1, 2] {
            assert_eq!(
                server.send(&frame, None).unwrap_err().kind(),
                io::ErrorKind::WouldBlock
            );
            assert!(
                client
                    .read(|bytes| Ok(
                        bytes.len() == MAX_FRAME_SIZE && bytes.iter().all(|b| *b == byte)
                    ))
                    .unwrap()
                    .unwrap()
            );
        }
        server.send(&frame, None).unwrap();
        let received = client.recv::<Wire>().unwrap().unwrap();
        assert_eq!(received.message.encode().unwrap(), encoded);
        assert!(client.recv::<Wire>().unwrap().is_none());
        assert!(server.is_idle());
        client.send(&Wire::Ready, None).unwrap();
        assert!(!server.is_idle());
        drop(client);
        assert!(matches!(
            server.recv::<Wire>().unwrap().unwrap().message,
            Wire::Ready
        ));
        assert!(!server.is_idle());
        assert!(
            matches!(server.recv::<Wire>(), Err(e) if e.kind() == io::ErrorKind::UnexpectedEof)
        );
    }
}
