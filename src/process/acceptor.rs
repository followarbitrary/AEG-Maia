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

#[cfg(windows)]
pub(super) fn listen_tcp(socket: &socket2::Socket) -> io::Result<()> {
    use windows_sys::Win32::Networking::WinSock::{WSAEINVAL, WSAEOPNOTSUPP};
    // WinSock2.h defines SOMAXCONN_HINT(n) as -n. Microsoft TCP can cap a
    // positive backlog well below the requested value. Leave room for a
    // connection burst while workers service existing sockets. Other service
    // providers may reject the hint, so keep the previous positive fallback.
    const BACKLOG_HINT: i32 = -4096;
    match socket.listen(BACKLOG_HINT) {
        Err(err) if matches!(err.raw_os_error(), Some(WSAEINVAL | WSAEOPNOTSUPP)) => {
            socket.listen(1024)
        }
        result => result,
    }
}

// epoll and WSAPoll can wake multiple workers for the same listener. A
// worker that wins the accept lock first should not monopolize a small
// burst of persistent connections. Grow the batch under sustained load.
#[derive(Default)]
struct AcceptBurst {
    ready: bool,
    full_turns: usize,
    #[cfg(target_os = "linux")]
    deferrals: u8,
}

impl AcceptBurst {
    fn next_turn(&mut self) {
        if !std::mem::take(&mut self.ready) {
            self.full_turns = 0;
        }
    }

    fn budget(&mut self, workers: usize) -> usize {
        self.ready = true;
        if workers == 1 {
            ACCEPT_BATCH
        } else {
            1 << (self.full_turns / 4).min(ACCEPT_BATCH.ilog2() as usize)
        }
    }

    #[cfg(target_os = "linux")]
    fn limit(&mut self, budget: usize, hint: usize) -> usize {
        // The listener is level-triggered. Give less loaded workers a
        // bounded head start without sleeping or disabling the listener.
        if hint == 0 && self.deferrals < 3 {
            self.deferrals += 1;
            return 0;
        }
        self.deferrals = 0;
        hint.clamp(1, budget)
    }

    fn completed(&mut self, accepted: usize, budget: usize) {
        if accepted == budget {
            self.full_turns = self.full_turns.saturating_add(1);
        } else {
            self.full_turns = 0;
        }
    }
}

struct Listener {
    binding: ListenerBinding,
    socket: Option<TcpListener>,
    module_index: usize,
    registered: bool,
    retry_after: Option<Instant>,
    last_pressure_log: Option<Instant>,
    burst: AcceptBurst,
}
pub(super) struct Acceptor {
    listeners: Vec<Listener>,
    accepted: Vec<AcceptedConnection>,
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
                burst: AcceptBurst::default(),
            });
        }
        Ok(Self {
            listeners: result,
            accepted: Vec::new(),
        })
    }
    #[cfg(windows)]
    pub(super) fn wait_windows<'a>(
        &'a self,
        connector: &crate::net::Connector,
        managed: impl Iterator<Item = &'a std::net::UdpSocket>,
        timeout_ms: i32,
        ready_tokens: &mut Vec<u64>,
    ) -> io::Result<bool> {
        let listeners = self
            .listeners
            .iter()
            .enumerate()
            .filter(|(_, l)| l.registered)
            .map(|(i, l)| (i as u64 + 1, l.socket.as_ref().unwrap()));
        connector.wait_windows_managed(listeners, managed, timeout_ms, ready_tokens)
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
            listener.burst.next_turn();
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
            let workers = ctx.config.process.workers;
            let budget = listener.burst.budget(workers);
            #[cfg(target_os = "linux")]
            let budget = if workers > 1 {
                let hint = registry.modules()[listener.module_index].accept_budget(ctx, budget);
                let budget = listener.burst.limit(budget, hint);
                if budget == 0 {
                    continue;
                }
                budget
            } else {
                budget
            };
            // Allocate before acquiring the cross-process admission lock.
            let accepted = &mut self.accepted;
            accepted.reserve(budget);
            let Some(guard) = shared.try_accept_lock()? else {
                continue;
            };
            // Never execute business callbacks while holding the shared Accept Mutex.
            // Holding it only for a bounded batch also keeps QUIT/other listeners fair.
            let mut pressure = None;
            let mut fatal = None;
            for _ in 0..budget {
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
            listener.burst.completed(accepted.len(), budget);
            if let Some(error) = fatal {
                accepted.clear();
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
            let accepted = accepted.drain(..);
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

#[cfg(test)]
mod burst_tests {
    use super::*;

    #[test]
    fn multi_worker_accepts_share_small_bursts_then_drain_bounded_batches() {
        let mut burst = AcceptBurst::default();
        for expected in [1, 2, 4, 8, 16, 16] {
            for _ in 0..4 {
                burst.next_turn();
                let budget = burst.budget(8);
                assert_eq!(budget, expected);
                burst.completed(budget, budget);
            }
        }
        burst.next_turn();
        let budget = burst.budget(8);
        burst.completed(budget - 1, budget);
        burst.next_turn();
        assert_eq!(burst.budget(8), 1, "a short batch ends the burst");
        assert_eq!(AcceptBurst::default().budget(1), ACCEPT_BATCH);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_busy_worker_can_defer_but_must_still_service_the_listener() {
        let mut burst = AcceptBurst::default();
        for _ in 0..3 {
            assert_eq!(burst.limit(16, 0), 0);
        }
        assert_eq!(burst.limit(16, 0), 1);
        assert_eq!(burst.limit(16, 0), 0);
        assert_eq!(burst.limit(16, 3), 3);
        assert_eq!(burst.limit(2, usize::MAX), 2);
        assert_eq!(burst.limit(1, 0), 0);
    }

    #[test]
    fn lock_contention_does_not_grow_a_batch_and_idle_listeners_reset() {
        let mut burst = AcceptBurst::default();
        for _ in 0..32 {
            burst.next_turn();
            // A busy accept mutex means no completed batch for this worker.
            assert_eq!(burst.budget(2), 1);
        }
        for _ in 0..4 {
            burst.next_turn();
            let budget = burst.budget(2);
            burst.completed(budget, budget);
        }
        burst.next_turn();
        assert_eq!(burst.budget(2), 2);
        burst.next_turn(); // no readiness for this listener
        burst.next_turn();
        assert_eq!(burst.budget(2), 1);
    }

    #[cfg(windows)]
    #[test]
    fn winsock_listen_hint_supports_shared_nonblocking_accept() {
        use std::net::{SocketAddr, TcpStream};
        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let socket = socket2::Socket::new(
            socket2::Domain::IPV4,
            socket2::Type::STREAM,
            Some(socket2::Protocol::TCP),
        )
        .unwrap();
        crate::platform::windows::exclusive(&socket).unwrap();
        socket.set_nonblocking(true).unwrap();
        socket.bind(&addr.into()).unwrap();
        listen_tcp(&socket).unwrap();
        let first: TcpListener = socket.into();
        let second = first.try_clone().unwrap();
        let addr = first.local_addr().unwrap();
        let _clients =
            [0; 2].map(|_| TcpStream::connect_timeout(&addr, Duration::from_secs(2)).unwrap());
        let connector = crate::net::Connector::new();
        for listener in [&first, &second] {
            assert_eq!(connector.wait_windows(&[listener], 1000).unwrap(), [0]);
            listener.accept().unwrap();
        }
        assert_eq!(
            first.accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
    }
}
