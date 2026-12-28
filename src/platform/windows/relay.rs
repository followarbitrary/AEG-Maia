//! One bounded message pipe per UDP worker. The worker owns the only client
//! handle. New masters and workers duplicate the server end, never a control
//! channel or the receiver's peer directory.
use super::{Channel, Namespace, duplicate_handle, owned};
use crate::ipc::Packet;
use std::{
    collections::{BTreeMap, btree_map::Entry},
    io,
    os::windows::io::AsRawHandle,
    ptr::null_mut,
    sync::{Arc, Mutex},
};
use windows_sys::Win32::System::{
    Pipes::{
        GetNamedPipeHandleStateW, GetNamedPipeInfo, PIPE_NOWAIT, PIPE_SERVER_END, PIPE_TYPE_MESSAGE,
    },
    Threading::{OpenProcess, PROCESS_DUP_HANDLE},
};

struct Pipe {
    channel: Channel,
    // Prevent a source handle from being recycled between snapshot encoding
    // and the child's DuplicateHandle, even if its original reader exits.
    startup: Option<(u32, Vec<Arc<Sender>>)>,
}

pub(crate) struct Sender(Mutex<Pipe>);

impl std::fmt::Debug for Sender {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sender").finish_non_exhaustive()
    }
}

impl Sender {
    pub fn listen() -> io::Result<(String, Channel)> {
        let token = format!("quic-v1-{}", Namespace::new()?.0);
        let channel = Channel::listen_sized(&token, 64 * 1024, 0)?;
        Ok((token, channel))
    }

    pub fn new(channel: Channel, pid: u32, pinned: Vec<Arc<Self>>) -> Self {
        Self(Mutex::new(Pipe {
            channel,
            startup: Some((pid, pinned)),
        }))
    }

    /// The child connects and imports every external sender before Ready.
    pub fn verify(&self) -> io::Result<()> {
        let mut pipe = self.0.lock().unwrap();
        if let Some((pid, _)) = &pipe.startup {
            if !pipe.channel.verify_client(*pid)? {
                return Err(io::ErrorKind::NotConnected.into());
            }
            pipe.startup = None;
        }
        Ok(())
    }

    pub fn handle(&self) -> usize {
        let pipe = self.0.lock().unwrap();
        assert!(pipe.channel.verified.get());
        pipe.channel.pipe.as_raw_handle() as usize
    }

    // A worker can serve multiple listener indices through the same pipe.
    // The cache only spans one transfer from a single authenticated master.
    pub fn import(
        senders: &mut BTreeMap<usize, Arc<Self>>,
        pid: u32,
        handle: usize,
    ) -> io::Result<&mut Arc<Self>> {
        Ok(match senders.entry(handle) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(Arc::new(Self::duplicate_from(pid, handle)?)),
        })
    }

    pub fn duplicate_from(master_pid: u32, handle: usize) -> io::Result<Self> {
        // SAFETY: only import from the authenticated pipe server. The source
        // stays pinned through bootstrap. The new handle is non-inheritable.
        let master = unsafe { owned(OpenProcess(PROCESS_DUP_HANDLE, 0, master_pid)) }?;
        let pipe = duplicate_handle(&master, handle)?;
        let raw = pipe.as_raw_handle();
        let mut flags = 0;
        let mut mode = 0;
        // SAFETY: owned handle and initialized output words for both queries.
        unsafe {
            if GetNamedPipeInfo(raw, &mut flags, null_mut(), null_mut(), null_mut()) == 0
                || GetNamedPipeHandleStateW(
                    raw,
                    &mut mode,
                    null_mut(),
                    null_mut(),
                    null_mut(),
                    null_mut(),
                    0,
                ) == 0
            {
                return Err(io::Error::last_os_error());
            }
        }
        if flags & (PIPE_SERVER_END | PIPE_TYPE_MESSAGE) != PIPE_SERVER_END | PIPE_TYPE_MESSAGE
            || mode & PIPE_NOWAIT == 0
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(Self(Mutex::new(Pipe {
            channel: Channel {
                pipe,
                child: None,
                verified: true.into(),
                bootstrap: Default::default(),
            },
            startup: None,
        })))
    }

    pub fn is_alive(&self) -> bool {
        // The client never writes. Closing it breaks every sender.
        self.0.lock().unwrap().channel.is_idle()
    }

    pub fn send<T: Packet>(&self, message: &T, descriptor: Option<()>) -> io::Result<()> {
        self.0.lock().unwrap().channel.send(message, descriptor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relay_requires_the_expected_worker_and_pins_sources_through_ready() {
        let pid = std::process::id();
        let (token, pipe) = Sender::listen().unwrap();
        let _rx = Channel::connect(&token, pid).unwrap();
        let wrong = Sender::new(pipe, pid.wrapping_add(1), vec![]);
        assert_eq!(
            wrong.verify().unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        assert!(!wrong.is_alive());

        let (token, pipe) = Sender::listen().unwrap();
        let old_rx = Channel::connect(&token, pid).unwrap();
        let old = Arc::new(Sender::new(pipe, pid, vec![]));
        old.verify().unwrap();
        let pinned = Arc::downgrade(&old);
        let handle = old.handle();
        let (token, pipe) = Sender::listen().unwrap();
        let current = Sender::new(pipe, pid, vec![old]);
        let current_rx = Channel::connect(&token, pid).unwrap();
        // The old worker can finish while another worker starts. Its endpoint
        // must still be safe to import, and prunable immediately afterwards.
        drop(old_rx);
        assert!(pinned.upgrade().is_some());
        let mut senders = BTreeMap::new();
        let copy = Sender::import(&mut senders, pid, handle).unwrap().clone();
        assert!(Arc::ptr_eq(
            &copy,
            Sender::import(&mut senders, pid, handle).unwrap()
        ));
        current.verify().unwrap();
        assert!(pinned.upgrade().is_none());
        assert!(!copy.is_alive());
        assert!(current.is_alive());
        drop(current_rx);
        assert!(!current.is_alive());
    }
}
