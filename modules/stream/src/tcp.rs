//! Worker-private TCP proxy. One ready entry covers both endpoints and the
//! current connect/idle timer. No idle connection scans or per-stream threads.

use crate::balance::{Pool, Selection};
use crate::config::{MAX_BUFFER_BYTES, TcpOptions, TcpRoute};
use aeg_maia::memory::{BufferPool, ConnectionTableReclaim, PooledBuffer};
use aeg_maia::module::WorkerContext;
use aeg_maia::net::{
    AcceptedConnection, ConnectOptions, ConnectRequest, Connecting, Connection, Connector,
};
use aeg_maia::timer::{TimerId, TimerService};
use std::collections::{HashMap, VecDeque};
use std::io::{self, Read, Write};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Wake;
use std::time::{Duration, Instant};

const BATCH: usize = 64;
const BYTES_PER_DIRECTION: usize = 64 * 1024;
const CALLS_PER_DIRECTION: usize = 32;

type Ready = Arc<Mutex<VecDeque<u64>>>;

const CLIENT: u8 = 1;
const BACKEND: u8 = 2;
const TIMER: u8 = 4;
const RESUME: u8 = 8;

struct Signal {
    id: u64,
    ready: Ready,
    pending: AtomicU8,
}

impl Signal {
    fn notify(&self, events: u8) {
        if self.pending.fetch_or(events, Ordering::AcqRel) == 0 {
            self.ready
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push_back(self.id);
        }
    }
}

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.notify(BACKEND);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.notify(BACKEND);
    }
}

struct ClientWake(Arc<Signal>);

impl Wake for ClientWake {
    fn wake(self: Arc<Self>) {
        self.0.notify(CLIENT);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.notify(CLIENT);
    }
}

struct Route {
    options: TcpOptions,
    pool: Pool,
    live: usize,
    bucket: usize,
}

pub(crate) struct Tcp {
    listeners: HashMap<String, usize>,
    routes: Vec<Route>,
    scratch: [Option<PooledBuffer>; MAX_BUFFER_BYTES.ilog2() as usize + 1],
    sessions: HashMap<u64, Session>,
    reclaim: ConnectionTableReclaim,
    next_id: u64,
    ready: Ready,
}

impl Tcp {
    pub(crate) fn new(routes: Vec<TcpRoute>) -> Self {
        let mut listeners = HashMap::with_capacity(routes.len());
        let mut entries = Vec::with_capacity(routes.len());
        for route in routes {
            let options = route.options();
            listeners.insert(route.name, entries.len());
            entries.push(Route {
                options,
                pool: Pool::new(route.backends, route.balance),
                live: 0,
                bucket: options.buffer_bytes.next_power_of_two().ilog2() as usize,
            });
        }
        Self {
            listeners,
            routes: entries,
            scratch: Default::default(),
            sessions: HashMap::new(),
            reclaim: ConnectionTableReclaim::default(),
            next_id: 0,
            ready: Ready::default(),
        }
    }

    pub(crate) fn accept(
        &mut self,
        listener: &str,
        mut client: AcceptedConnection,
        ctx: &WorkerContext,
    ) {
        let Some(&index) = self.listeners.get(listener) else {
            return;
        };
        let route = &mut self.routes[index];
        let Some(id) = self.next_id.checked_add(1) else {
            return;
        };
        if route.live >= route.options.max_connections
            || client.set_tcp_nodelay(true).is_err()
            || ctx.connector.register_connection(&client).is_err()
        {
            return;
        }
        self.next_id = id;
        route.live += 1;
        let signal = Arc::new(Signal {
            id,
            ready: self.ready.clone(),
            pending: AtomicU8::new(0),
        });
        // A one-shot check catches an early reset without consuming client
        // bytes or spinning on queued input while the backend connects.
        client.watch_io(Arc::new(ClientWake(signal.clone())).into());
        client.set_interest_once(true, false);
        signal.notify(RESUME);
        self.sessions.insert(
            id,
            Session {
                route: index,
                deadline: Instant::now() + Duration::from_millis(route.options.connect_budget_ms),
                signal,
                backend: route.pool.select(),
                client,
                upstream: Upstream::New,
                upload: Pipe::default(),
                download: Pipe::default(),
                alarm: Alarm {
                    timers: ctx.timers.clone(),
                    current: None,
                },
            },
        );
    }

    pub(crate) fn tick(&mut self, ctx: &WorkerContext) {
        // Snapshot before doing I/O. A retry or a busy stream's continuation
        // always goes to the back, even when the queue had just one entry.
        let mut batch = [0; BATCH];
        let count = {
            let mut ready = self.ready.lock().unwrap_or_else(|p| p.into_inner());
            let count = ready.len().min(BATCH);
            for (slot, id) in batch.iter_mut().zip(ready.drain(..count)) {
                *slot = id;
            }
            count
        };
        for id in &batch[..count] {
            let Some(session) = self.sessions.get_mut(id) else {
                continue;
            };
            let route = &mut self.routes[session.route];
            let spare = &mut self.scratch[route.bucket];
            if !matches!(session.advance(route, ctx, spare), Ok(true)) {
                route.live -= 1;
                self.sessions.remove(id);
            }
        }
        if let Some(target) = self
            .reclaim
            .target(self.sessions.len(), self.sessions.capacity())
        {
            self.sessions.shrink_to(target);
            self.ready
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .shrink_to(target);
            if self.sessions.is_empty() {
                self.scratch = Default::default();
            }
        }
    }

    pub(crate) fn has_pending_work(&self) -> bool {
        !self
            .ready
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty()
    }

    pub(crate) fn is_drained(&self) -> bool {
        self.sessions.is_empty()
    }
}

struct Alarm {
    timers: TimerService,
    current: Option<(TimerId, Instant)>,
}

impl Alarm {
    fn take_events(&mut self, signal: &Signal) -> u8 {
        let events = signal.pending.swap(0, Ordering::AcqRel);
        if events & TIMER != 0 {
            self.current = None;
        }
        events
    }

    fn arm(&mut self, deadline: Instant, signal: &Arc<Signal>) -> io::Result<()> {
        if let Some((id, at)) = self.current {
            // Keep an earlier check. On firing, compare with the session's
            // actual deadline and rearm once, instead of resetting per packet.
            if at <= deadline {
                return Ok(());
            }
            if self
                .timers
                .reset_at(id, deadline)
                .map_err(io::Error::other)?
            {
                self.current = Some((id, deadline));
                return Ok(());
            }
        }
        let wake = signal.clone();
        let id = self
            .timers
            .schedule_at(deadline, move |_| wake.notify(TIMER))
            .map_err(io::Error::other)?;
        self.current = Some((id, deadline));
        Ok(())
    }
}

impl Drop for Alarm {
    fn drop(&mut self) {
        if let Some((id, _)) = self.current {
            self.timers.cancel(id);
        }
    }
}

enum Upstream {
    New,
    Connecting(Connecting),
    Established(Connection),
}

struct Session {
    route: usize,
    deadline: Instant,
    signal: Arc<Signal>,
    backend: Selection,
    client: Connection,
    upstream: Upstream,
    upload: Pipe,
    download: Pipe,
    alarm: Alarm,
}

// Bound total resource retention even when every backend times out.
fn attempt_timeout(cap: Duration, end: Instant, now: Instant, alternatives: u32) -> Duration {
    cap.min(end.saturating_duration_since(now) / (1 + alternatives))
}

fn retryable(error: &io::Error) -> bool {
    use io::ErrorKind::*;
    matches!(
        error.kind(),
        ConnectionRefused
            | ConnectionReset
            | ConnectionAborted
            | TimedOut
            | HostUnreachable
            | NetworkUnreachable
            | NotConnected
            | BrokenPipe
    )
}

impl Session {
    fn establish(
        &mut self,
        connector: &Connector,
        options: TcpOptions,
    ) -> io::Result<Option<Connection>> {
        if matches!(self.upstream, Upstream::New) {
            // The actual destination of a wildcard listener is known only
            // after accept. Avoid getsockname for unambiguous routes.
            let address = self.backend.endpoint().address();
            if options.wildcard_port == Some(address.port()) && self.client.local_addr()? == address
            {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            let timeout = attempt_timeout(
                Duration::from_millis(options.connect_timeout_ms),
                self.deadline,
                Instant::now(),
                self.backend.alternatives(),
            );
            let options = ConnectOptions::new(timeout)?.with_tcp_nodelay(true);
            let request = ConnectRequest::new(self.backend.endpoint(), options);
            self.upstream = Upstream::Connecting(connector.connect(request)?);
        }
        let Upstream::Connecting(attempt) = &mut self.upstream else {
            unreachable!()
        };
        let connected = attempt.poll()?;
        if connected.is_none() {
            let deadline = attempt.watch_io(self.signal.clone().into())?;
            self.alarm.arm(deadline.min(self.deadline), &self.signal)?;
        }
        Ok(connected)
    }

    fn advance(
        &mut self,
        route: &mut Route,
        ctx: &WorkerContext,
        spare: &mut Option<PooledBuffer>,
    ) -> io::Result<bool> {
        let events = self.alarm.take_events(&self.signal);
        if Instant::now() >= self.deadline {
            return Ok(false);
        }
        let mut progress = false;
        if !matches!(self.upstream, Upstream::Established(_)) {
            if events & CLIENT != 0 {
                self.client.check_plain_error()?;
            }
            if events & (BACKEND | TIMER | RESUME) == 0 {
                return Ok(true);
            }
            match self.establish(&ctx.connector, route.options) {
                Ok(None) => return Ok(true),
                Ok(Some(mut socket)) => {
                    self.client.set_interest(true, false);
                    socket.watch_io(self.signal.clone().into());
                    self.upstream = Upstream::Established(socket);
                    progress = true;
                }
                // Never fail over after establishment. Neither direction is
                // safe to replay, even if the client has sent no bytes yet.
                Err(error) if retryable(&error) && self.backend.retry(&mut route.pool) => {
                    // A prior client data notification may have disarmed the
                    // one-shot watch. Check for a later reset before retrying.
                    self.client.check_plain_error()?;
                    self.upstream = Upstream::New;
                    self.signal.notify(RESUME);
                    return Ok(true);
                }
                Err(error) => return Err(error),
            }
        }
        let Upstream::Established(server) = &mut self.upstream else {
            unreachable!()
        };
        let mut scratch = Scratch {
            pool: &ctx.pool,
            bytes: route.options.buffer_bytes,
            spare,
        };
        let previous = (self.upload.wait, self.download.wait);
        if self.upload.ready(events, CLIENT, BACKEND) {
            self.upload
                .pump(&mut self.client, server, &mut scratch, &mut progress)?;
        }
        if self.download.ready(events, BACKEND, CLIENT) {
            self.download
                .pump(server, &mut self.client, &mut scratch, &mut progress)?;
        }
        let (upload, download) = (self.upload.wait, self.download.wait);
        if upload == Wait::Finished && download == Wait::Finished {
            return Ok(false);
        }
        if previous != (upload, download) {
            self.client
                .set_interest(upload == Wait::Read, download == Wait::Write);
            server.set_interest(download == Wait::Read, upload == Wait::Write);
        }
        if progress {
            self.deadline = Instant::now() + Duration::from_millis(route.options.idle_timeout_ms);
        }
        self.alarm.arm(self.deadline, &self.signal)?;
        if upload == Wait::Yield || download == Wait::Yield {
            self.signal.notify(RESUME);
        }
        Ok(true)
    }
}

// Each worker shares at most one spare per power-of-two size class across
// listeners. Only bytes read in this turn are exposed to the destination.
// A blocked direction takes exclusive ownership until its write completes.
struct Scratch<'a> {
    pool: &'a BufferPool,
    bytes: usize,
    spare: &'a mut Option<PooledBuffer>,
}

struct Chunk {
    buffer: PooledBuffer,
    start: usize,
    end: usize,
}

#[derive(Default)]
struct Pipe {
    pending: Option<Chunk>,
    wait: Wait,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Wait {
    Read,
    Write,
    #[default]
    Yield,
    Finished,
}

impl Pipe {
    fn ready(&self, events: u8, source: u8, dest: u8) -> bool {
        match self.wait {
            Wait::Read => events & source != 0,
            Wait::Write => events & dest != 0,
            Wait::Yield => true,
            Wait::Finished => false,
        }
    }

    fn pump(
        &mut self,
        source: &mut Connection,
        dest: &mut Connection,
        scratch: &mut Scratch<'_>,
        progress: &mut bool,
    ) -> io::Result<()> {
        self.wait = self.copy(source, dest, scratch, progress, |socket| {
            #[cfg(target_os = "linux")]
            {
                socket.can_park_read()
            }
            #[cfg(not(target_os = "linux"))]
            {
                let _ = socket;
                false
            }
        })?;
        if self.wait == Wait::Finished {
            // EOF is only consumed after all preceding bytes were sent.
            // FIN in this direction leaves the reverse pipe active.
            dest.shutdown_write()?;
            *progress = true;
        }
        Ok(())
    }

    fn copy<R: Read>(
        &mut self,
        source: &mut R,
        dest: &mut impl Write,
        scratch: &mut Scratch<'_>,
        progress: &mut bool,
        can_park: impl Fn(&R) -> bool,
    ) -> io::Result<Wait> {
        // Never carry a drained-edge hint across a write stall or yield.
        let mut drained = false;
        let mut budget = BYTES_PER_DIRECTION;
        for _ in 0..CALLS_PER_DIRECTION {
            if let Some(chunk) = &mut self.pending {
                match dest.write(&chunk.buffer[chunk.start..chunk.end]) {
                    Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                    Ok(n) => {
                        *progress = true;
                        chunk.start += n;
                        if chunk.start == chunk.end {
                            *scratch.spare = Some(self.pending.take().unwrap().buffer);
                            if drained {
                                return Ok(Wait::Read);
                            }
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(Wait::Write),
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e),
                }
                // Immediately retry reading when the destination unblocks.
                // Linux may have no further edge for bytes already queued.
                continue;
            }
            if budget == 0 {
                break;
            }
            let buf = scratch
                .spare
                .get_or_insert_with(|| scratch.pool.acquire(scratch.bytes.next_power_of_two()));
            let requested = scratch.bytes.min(budget);
            match source.read(&mut buf[..requested]) {
                Ok(0) => return Ok(Wait::Finished),
                Ok(n) => {
                    *progress = true;
                    drained = n < requested && can_park(source);
                    budget -= n;
                    self.pending = Some(Chunk {
                        buffer: scratch.spare.take().unwrap(),
                        start: 0,
                        end: n,
                    });
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(Wait::Read),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
        Ok(Wait::Yield)
    }
}

#[cfg(test)]
mod tests;
