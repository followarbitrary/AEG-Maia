//! Worker-private listener reactor. Only the master creates/binds listening sockets.
//! The worker accepts kernel-created connections and dispatches them to module callbacks.
#[cfg(target_os = "linux")]
use {crate::platform::Poller, std::os::fd::AsRawFd};
#[cfg(all(test, target_os = "linux"))]
#[path = "acceptor_tests.rs"]
mod tests;
use super::Result;
use crate::{
    logging::Level,
    memory::SharedMemory,
    module::{Registry, WorkerContext},
    net::{AcceptedConnection, ListenerBinding},
};
use std::{
    io,
    net::TcpListener,
    time::{Duration, Instant},
};

fn resource_pressure(error: &io::Error) -> bool {
    #[cfg(target_os = "linux")]
    return matches!(
        error.raw_os_error(),
        Some(libc::EMFILE | libc::ENFILE | libc::ENOBUFS | libc::ENOMEM)
    );
    #[cfg(windows)]
    {
        use windows_sys::Win32::Networking::WinSock::{WSAEMFILE, WSAENOBUFS};
        matches!(error.raw_os_error(), Some(WSAEMFILE | WSAENOBUFS))
    }
}
const ACCEPT_BATCH: usize = 16;
struct Listener {
    binding: ListenerBinding,
    socket: Option<TcpListener>,
    module_index: usize,
    registered: bool,
    retry_after: Option<Instant>,
    last_pressure_log: Option<Instant>,
}
pub(super) struct Acceptor {
    listeners: Vec<Listener>,
}
impl Acceptor {
    pub(super) fn new(
        listeners: Vec<(ListenerBinding, TcpListener)>,
        registry: &Registry,
    ) -> Result<Self> {
        let mut result = Vec::with_capacity(listeners.len());
        for (binding, socket) in listeners {
            let module_index = registry
                .modules()
                .iter()
                .position(|module| module.name() == binding.module)
                .ok_or_else(|| format!("listener references unknown module {}", binding.module))?;
            socket.set_nonblocking(true)?;
            result.push(Listener {
                binding,
                socket: Some(socket),
                module_index,
                registered: false,
                retry_after: None,
                last_pressure_log: None,
            });
        }
        Ok(Self { listeners: result })
    }
    #[cfg(windows)]
    pub(super) fn wait_windows(
        &self,
        connector: &crate::net::Connector,
        timeout_ms: i32,
    ) -> io::Result<Vec<u64>> {
        let (tokens, sockets): (Vec<_>, Vec<_>) = self
            .listeners
            .iter()
            .enumerate()
            .filter(|(_, l)| l.registered)
            .map(|(i, l)| (i as u64 + 1, l.socket.as_ref().unwrap()))
            .unzip();
        connector
            .wait_windows(&sockets, timeout_ms)
            .map(|indices| indices.into_iter().map(|i| tokens[i]).collect())
    }

    pub(super) fn activate(&mut self, #[cfg(target_os = "linux")] poller: &Poller) -> Result<()> {
        for (index, listener) in self.listeners.iter_mut().enumerate() {
            if !listener.registered {
                let socket = listener
                    .socket
                    .as_ref()
                    .ok_or("cannot reactivate a closed listener")?;
                #[cfg(windows)]
                let _ = (index, socket);
                #[cfg(target_os = "linux")]
                poller.add(socket.as_raw_fd(), index as u64 + 1)?;
                listener.registered = true;
                listener.retry_after = None;
            }
        }
        Ok(())
    }
    pub(super) fn quiesce(&mut self, #[cfg(target_os = "linux")] poller: &Poller) -> Result<()> {
        for listener in &mut self.listeners {
            if listener.registered {
                #[cfg(target_os = "linux")]
                if let Some(socket) = &listener.socket {
                    poller.delete(socket.as_raw_fd())?;
                }
                listener.registered = false;
            }
            // Existing accepted connections have independent fds. Do not keep a
            // removed listening port alive for the lifetime of draining clients.
            listener.socket.take();
            listener.retry_after = None;
        }
        Ok(())
    }
    pub(super) fn dispatch(
        &mut self,
        tokens: &[u64],
        shared: &SharedMemory,
        registry: &Registry,
        ctx: &WorkerContext,
        #[cfg(target_os = "linux")] poller: &Poller,
    ) -> Result<()> {
        for (index, listener) in self.listeners.iter_mut().enumerate() {
            if listener.retry_after.is_some_and(|at| Instant::now() >= at) {
                if let Some(socket) = &listener.socket {
                    #[cfg(windows)]
                    let _ = (index, socket);
                    #[cfg(target_os = "linux")]
                    poller.add(socket.as_raw_fd(), index as u64 + 1)?;
                    listener.registered = true;
                }
                listener.retry_after = None;
            }
        }
        for &token in tokens.iter().filter(|&&token| token != 0) {
            let Some(listener) = self
                .listeners
                .get_mut((token - 1) as usize)
                .filter(|listener| listener.registered)
            else {
                continue;
            };
            // Allocate before acquiring the cross-process admission lock.
            let mut accepted = Vec::with_capacity(ACCEPT_BATCH);
            let Some(guard) = shared.try_accept_lock()? else {
                continue;
            };
            // Never execute business callbacks while holding the shared Accept Mutex.
            // Holding it only for a bounded batch also keeps QUIT/other listeners fair.
            let mut pressure = None;
            let mut fatal = None;
            for _ in 0..ACCEPT_BATCH {
                match listener
                    .socket
                    .as_ref()
                    .expect("registered listener owns a socket")
                    .accept()
                {
                    Ok((stream, _)) => {
                        if let Err(error) = stream.set_nonblocking(true) {
                            fatal = Some(error);
                            break;
                        }
                        accepted.push(AcceptedConnection::new(stream));
                    }
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                    Err(error)
                        if crate::net::socket_interrupted(&error)
                            || error.kind() == io::ErrorKind::ConnectionAborted
                            // Winsock reports a reset if a queued client leaves before accept.
                            || (cfg!(windows) && error.kind() == io::ErrorKind::ConnectionReset) =>
                    {
                        continue;
                    }
                    Err(error) if resource_pressure(&error) => {
                        pressure = Some(error);
                        break;
                    }
                    Err(error) => {
                        fatal = Some(error);
                        break;
                    }
                }
            }
            drop(guard);
            if let Some(error) = fatal {
                return Err(error.into());
            }
            if let Some(error) = pressure {
                #[cfg(target_os = "linux")]
                poller.delete(listener.socket.as_ref().unwrap().as_raw_fd())?;
                listener.registered = false;
                let now = Instant::now();
                listener.retry_after = Some(now + Duration::from_millis(100));
                if listener
                    .last_pressure_log
                    .is_none_or(|last| now.duration_since(last) >= Duration::from_secs(1))
                {
                    // Logging can block: never do it while holding Accept Mutex.
                    ctx.logger.report(
                        Level::Warn,
                        "acceptor",
                        format_args!(
                            "worker: accept resource pressure listener={}: {error}",
                            listener.binding.name
                        ),
                    );
                    listener.last_pressure_log = Some(now);
                }
            }
            let module = &registry.modules()[listener.module_index];
            for connection in accepted {
                if let Err(error) = module.on_connection(&listener.binding.name, connection, ctx) {
                    // The callback owns this connection: an application rejection does
                    // not turn one bad client into a worker-wide restart.
                    ctx.logger.report(
                        Level::Warn,
                        "acceptor",
                        format_args!(
                            "worker: connection callback module={} listener={}: {error}",
                            listener.binding.module, listener.binding.name
                        ),
                    );
                }
            }
        }
        Ok(())
    }
}
