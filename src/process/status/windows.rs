//! Read-only, session-local pipe. Connecting requests one snapshot. The
//! supervisor never waits for the reader, even when the snapshot spans frames.
use super::{MAX_BYTES, TIMEOUT};
use crate::{
    ipc::{MAX_FRAME_SIZE, Packet},
    platform::windows::{Channel, FileId, file_id, owned},
    process::{PidFile, master::upgrade::identity},
};
use std::{
    borrow::Cow,
    fs::File,
    io,
    os::windows::io::AsRawHandle,
    time::{Duration, Instant},
};
use windows_sys::Win32::{
    Foundation::ERROR_PIPE_BUSY,
    System::Threading::{GetCurrentProcess, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION},
};

fn address(id: FileId, pid: u32) -> String {
    format!("status-v1-{pid}-{}-{}-{}", id.0, id.1, id.2)
}

fn verify_client(pid: u32) -> io::Result<()> {
    // SAFETY: use the kernel-reported pipe client PID. Only token query
    // rights are needed, even if the supervisor runs elevated.
    unsafe {
        let peer = owned(OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid))?;
        if identity(peer.as_raw_handle())? != identity(GetCurrentProcess())? {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
    }
    Ok(())
}

// The first byte marks the final message, so a disconnect cannot make a
// partial snapshot look complete. Every non-final message has a full payload.
struct Chunk<'a> {
    last: bool,
    data: Cow<'a, [u8]>,
}

impl Packet for Chunk<'_> {
    fn encode(&self) -> io::Result<Vec<u8>> {
        let mut bytes = Vec::with_capacity(self.data.len() + 1);
        bytes.push(u8::from(self.last));
        bytes.extend_from_slice(&self.data);
        Ok(bytes)
    }

    fn decode(bytes: &[u8]) -> io::Result<Self> {
        let last = match bytes.first() {
            Some(0) if bytes.len() == MAX_FRAME_SIZE => false,
            Some(1) if (2..=MAX_FRAME_SIZE).contains(&bytes.len()) => true,
            _ => return Err(io::ErrorKind::InvalidData.into()),
        };
        Ok(Self {
            last,
            data: bytes[1..].to_vec().into(),
        })
    }

    fn descriptor_count(&self) -> usize {
        0
    }
}

struct Reply {
    bytes: Vec<u8>,
    sent: usize,
    deadline: Instant,
}

pub(super) struct Endpoint {
    pipe: Channel,
    reply: Option<Reply>,
}

impl Endpoint {
    pub(super) fn bind(pid: &PidFile) -> io::Result<Self> {
        Ok(Self {
            pipe: Channel::listen(&address(pid.id, std::process::id()))?,
            reply: None,
        })
    }

    pub(super) fn serve(&mut self, snapshot: impl FnOnce() -> Vec<u8>) {
        if self.reply.is_none() {
            match self.pipe.accept_client(verify_client) {
                Ok(None) => return,
                Err(_) => {
                    self.pipe.disconnect();
                    return;
                }
                Ok(Some(())) => {
                    self.reply = Some(Reply {
                        bytes: snapshot(),
                        sent: 0,
                        deadline: Instant::now() + TIMEOUT,
                    });
                }
            }
        }
        let reply = self.reply.as_mut().unwrap();
        if Instant::now() < reply.deadline
            && self.pipe.is_idle()
            && (1..=MAX_BYTES).contains(&reply.bytes.len())
        {
            // DisconnectNamedPipe discards unread replies. Wait for client EOF
            // or expiry after the last packet, never flush a blocking pipe.
            if reply.sent == reply.bytes.len() {
                return;
            }
            let end = (reply.sent + MAX_FRAME_SIZE - 1).min(reply.bytes.len());
            let chunk = Chunk {
                last: end == reply.bytes.len(),
                data: reply.bytes[reply.sent..end].into(),
            };
            match self.pipe.send(&chunk, None) {
                Ok(()) => {
                    reply.sent = end;
                    return;
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return,
                Err(_) => {}
            }
        }
        self.reply = None;
        self.pipe.disconnect();
    }
}

pub(super) fn query(file: &File, pid: i32) -> io::Result<Vec<u8>> {
    let deadline = Instant::now() + TIMEOUT;
    let name = address(file_id(file)?, pid as u32);
    // A preceding client may have closed since the last supervisor turn.
    let pipe = loop {
        match Channel::connect(&name, pid as u32) {
            Ok(pipe) => break pipe,
            Err(e) if e.raw_os_error() == Some(ERROR_PIPE_BUSY as i32) => {
                if Instant::now() >= deadline {
                    return Err(io::ErrorKind::TimedOut.into());
                }
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(e) => return Err(e),
        }
    };
    let mut snapshot = Vec::new();
    loop {
        if Instant::now() >= deadline {
            return Err(io::ErrorKind::TimedOut.into());
        }
        let Some(chunk) = pipe.recv::<Chunk>()? else {
            std::thread::sleep(Duration::from_millis(1));
            continue;
        };
        let chunk = chunk.message;
        if snapshot.len() + chunk.data.len() > MAX_BYTES {
            return Err(io::ErrorKind::InvalidData.into());
        }
        snapshot.extend_from_slice(&chunk.data);
        if chunk.last {
            return Ok(snapshot);
        }
    }
}

#[test]
fn status_pipe_serves_consecutive_multiframe_snapshots() {
    let unique = crate::platform::windows::Namespace::new().unwrap();
    let path = std::env::temp_dir().join(format!("maia-status-{}.pid", unique.0));
    let pid = PidFile::prepare(&path, &[]).unwrap();
    let mut endpoint = Endpoint::bind(&pid).unwrap();
    let file = pid.file.try_clone().unwrap();
    let request = std::thread::spawn(move || {
        for i in 1..=2 {
            let received = query(&file, std::process::id() as i32).unwrap();
            assert_eq!(received, vec![i; MAX_FRAME_SIZE * 2 + 1]);
        }
    });
    let mut count = 0;
    let until = Instant::now() + TIMEOUT * 3;
    while !request.is_finished() {
        assert!(Instant::now() < until);
        endpoint.serve(|| {
            count += 1;
            vec![count; MAX_FRAME_SIZE * 2 + 1]
        });
        std::thread::sleep(Duration::from_millis(1));
    }
    request.join().unwrap();
    assert_eq!(count, 2);
    drop(pid);
    std::fs::remove_file(path).unwrap();
}
