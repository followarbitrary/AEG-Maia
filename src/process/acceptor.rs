//! Worker-private listener reactor. Only the master creates/binds listening sockets.
//! The worker accepts kernel-created connections and dispatches them to module callbacks.
#[cfg(test)]
#[path = "acceptor_tests.rs"]
mod tests;
use super::Result;
use crate::{
    logging::Level,
    memory::SharedMemory,
    module::{Registry, WorkerContext},
    net::{AcceptedConnection, ListenerBinding},
    platform::Poller,
};
use std::{
    io,
    net::TcpListener,
    os::fd::AsRawFd,
    time::{Duration, Instant},
};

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
    pub(super) fn activate(&mut self, poller: &Poller) -> Result<()> {
        for (index, listener) in self.listeners.iter_mut().enumerate() {
            if !listener.registered {
                let socket = listener
                    .socket
                    .as_ref()
                    .ok_or("cannot reactivate a closed listener")?;
                poller.add(socket.as_raw_fd(), index as u64 + 1)?;
                listener.registered = true;
                listener.retry_after = None;
            }
        }
        Ok(())
    }
    pub(super) fn quiesce(&mut self, poller: &Poller) -> Result<()> {
        for listener in &mut self.listeners {
            if listener.registered {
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
        poller: &Poller,
    ) -> Result<()> {
        for (index, listener) in self.listeners.iter_mut().enumerate() {
            if listener.retry_after.is_some_and(|at| Instant::now() >= at) {
                if let Some(socket) = &listener.socket {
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
                        if error.kind() == io::ErrorKind::Interrupted
                            || error.kind() == io::ErrorKind::ConnectionAborted =>
                    {
                        continue;
                    }
                    Err(error)
                        if matches!(
                            error.raw_os_error(),
                            Some(libc::EMFILE | libc::ENFILE | libc::ENOBUFS | libc::ENOMEM)
                        ) =>
                    {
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
                let socket = listener
                    .socket
                    .as_ref()
                    .expect("registered listener owns a socket");
                poller.delete(socket.as_raw_fd())?;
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
