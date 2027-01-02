//! Worker-private TCP proxy. One ready entry covers both endpoints and the
//! current connect/idle timer. No idle connection scans or per-stream threads.

mod attempt;
mod ingress;
mod rate;

use crate::balance::{Pools, Selection};
use crate::config::{MAX_BUFFER_BYTES, TcpOptions, TcpRoute};
use crate::shared::IpLease;
use crate::transport::Transport;
use aeg_maia::memory::{BufferPool, ConnectionTableReclaim, PooledBuffer};
use aeg_maia::module::WorkerContext;
use aeg_maia::net::{
    AcceptedConnection, Connection,
    proxy_protocol::{Progress, ProxyEndpoints},
};
use aeg_maia::timer::{TimerId, TimerService};
use attempt::Attempt;
use ingress::Ingress;
use rate::Rate;
use std::collections::{HashMap, VecDeque};
use std::io::{self, Read, Write};
use std::net::IpAddr;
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
    pools: Pools,
    transport: Transport,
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
    pub(crate) fn new(routes: Vec<(TcpRoute, Pools, Transport)>) -> Self {
        let mut listeners = HashMap::with_capacity(routes.len());
        let mut entries = Vec::with_capacity(routes.len());
        for (route, pools, transport) in routes {
            let options = route.options();
            listeners.insert(route.name, entries.len());
            entries.push(Route {
                options,
                pools,
                transport,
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
        let Ok(ingress) = Ingress::new(&client, &route.transport) else {
            return;
        };
        self.next_id = id;
        route.live += 1;
        let signal = Arc::new(Signal {
            id,
            ready: self.ready.clone(),
            pending: AtomicU8::new(0),
        });
        client.watch_io(Arc::new(ClientWake(signal.clone())).into());
        signal.notify(RESUME);
        self.sessions.insert(
            id,
            Session {
                route: index,
                deadline: Instant::now() + Duration::from_millis(route.options.connect_budget_ms),
                signal,
                backend: None,
                lease: None,
                retry_at: None,
                client,
                phase: Phase::Accepting(ingress),
                upload: Pipe::new(route.options.upload_rate),
                download: Pipe::new(route.options.download_rate),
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

enum Setup {
    Ready,
    Closed,
    Pending,
    Yield,
    Busy,
}

enum Phase {
    Accepting(Ingress),
    Selecting {
        ip: IpAddr,
        name: Option<String>,
        endpoints: Option<Box<ProxyEndpoints>>,
    },
    Retrying(Option<Box<ProxyEndpoints>>),
    Connecting(Attempt),
    Established {
        server: Connection,
        written: TlsWrites,
    },
}

// TLS writes only queue plaintext. The reactor can continue draining
// ciphertext (including the final close_notify) while both pipes are parked.
struct TlsWrites {
    client: Option<u64>,
    server: Option<u64>,
}

impl TlsWrites {
    fn advanced(
        &mut self,
        events: u8,
        client: impl FnOnce() -> u64,
        server: impl FnOnce() -> u64,
    ) -> bool {
        let mut advanced = false;
        if events & (CLIENT | TIMER) != 0 {
            if let Some(last) = &mut self.client {
                let current = client();
                advanced |= std::mem::replace(last, current) != current;
            }
        }
        if events & (BACKEND | TIMER) != 0 {
            if let Some(last) = &mut self.server {
                let current = server();
                advanced |= std::mem::replace(last, current) != current;
            }
        }
        advanced
    }
}

struct Session {
    route: usize,
    deadline: Instant,
    signal: Arc<Signal>,
    backend: Option<Selection>,
    lease: Option<IpLease>,
    retry_at: Option<Instant>,
    client: Connection,
    phase: Phase,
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
            | UnexpectedEof
            | InvalidData
    )
}

// A system resolver can return AAAA even if the host has no IPv6
// socket support. Fall through to other addresses without charging the
// peer. Do not conflate this with ephemeral port or descriptor exhaustion.
pub(crate) fn unsupported_family(error: &io::Error) -> bool {
    #[cfg(target_os = "linux")]
    {
        matches!(
            error.raw_os_error(),
            Some(libc::EAFNOSUPPORT | libc::EPFNOSUPPORT | libc::EPROTONOSUPPORT)
        )
    }
    #[cfg(windows)]
    {
        // WSAEPROTONOSUPPORT, WSAEPFNOSUPPORT and WSAEAFNOSUPPORT.
        matches!(error.raw_os_error(), Some(10043 | 10046 | 10047))
    }
    #[cfg(not(any(windows, target_os = "linux")))]
    {
        let _ = error;
        false
    }
}

impl Session {
    fn check_client(&self, route: &Route) -> io::Result<()> {
        if route.transport.server.is_some() {
            self.client.tls_ready().map(drop)
        } else {
            self.client.check_plain_error()
        }
    }

    fn setup(&mut self, route: &Route, ctx: &WorkerContext, events: u8) -> io::Result<Setup> {
        let deferred = self.retry_at.take().is_some();
        if let Phase::Accepting(ingress) = &mut self.phase {
            let step = ingress.poll(
                &mut self.client,
                route,
                &mut self.lease,
                &ctx.pool,
                &mut self.upload.pending,
            )?;
            if !matches!(step, Setup::Ready) {
                return Ok(step);
            }
            // Drop the completed capture even if the scheduler is busy.
            // The exact wire bytes are now owned by the upload pipe.
            self.phase = Phase::Selecting {
                ip: ingress.ip,
                name: ingress.name.take(),
                endpoints: ingress.endpoints.take(),
            };
        }
        // Recheck after a deferred reservation. A previous one-shot event
        // may have consumed the reset notification before the timer fired.
        if events & CLIENT != 0 || deferred || matches!(self.phase, Phase::Retrying(_)) {
            self.check_client(route)?;
        }
        let endpoints = match &mut self.phase {
            Phase::Selecting {
                ip,
                name,
                endpoints,
            } => {
                self.backend = match route.pools.try_select(*ip, name.as_deref()) {
                    Ok(Some(backend)) => Some(backend),
                    Ok(None) => return Ok(Setup::Closed),
                    Err(()) => return Ok(Setup::Busy),
                };
                Some(endpoints)
            }
            Phase::Retrying(endpoints) => match self.backend.as_mut().unwrap().try_retry() {
                Ok(true) => Some(endpoints),
                Ok(false) => return Ok(Setup::Closed),
                Err(()) => return Ok(Setup::Busy),
            },
            Phase::Connecting(_) => None,
            _ => unreachable!(),
        };
        let backend = self.backend.as_mut().unwrap();
        if let Some(endpoints) = endpoints {
            // A one-shot watch catches early resets without consuming
            // application data. TLS owns its transport interests.
            self.client.set_interest_once(true, false);
            self.phase = Phase::Connecting(Attempt::new(
                endpoints.take(),
                backend,
                route,
                self.deadline,
            ));
        } else if events & (BACKEND | TIMER | RESUME) == 0 {
            return Ok(Setup::Pending);
        }
        let Phase::Connecting(attempt) = &mut self.phase else {
            unreachable!()
        };
        match attempt.poll(
            &self.client,
            backend,
            route,
            &ctx.connector,
            &self.signal,
            self.deadline,
        ) {
            Ok(Progress::Ready(socket)) => {
                backend.success();
                self.client.set_interest(true, false);
                // Handshake bytes predate the idle interval.
                let written = TlsWrites {
                    client: route
                        .transport
                        .server
                        .is_some()
                        .then(|| self.client.tls_write_progress()),
                    server: route
                        .transport
                        .upstream
                        .is_some()
                        .then(|| socket.tls_write_progress()),
                };
                self.phase = Phase::Established {
                    server: socket,
                    written,
                };
                Ok(Setup::Ready)
            }
            Ok(Progress::Pending) => Ok(Setup::Pending),
            Ok(Progress::Yield) => Ok(Setup::Yield),
            Err(error) if retryable(&error) || unsupported_family(&error) => {
                if !unsupported_family(&error)
                    && (error.kind() != io::ErrorKind::TimedOut || attempt.started())
                {
                    backend.failure();
                }
                // Retire this socket before waiting for the next reservation.
                // A contended retry must not report the same failure twice.
                self.phase = Phase::Retrying(attempt.endpoints.take());
                Ok(Setup::Yield)
            }
            Err(error) => Err(error),
        }
    }

    fn advance(
        &mut self,
        route: &Route,
        ctx: &WorkerContext,
        spare: &mut Option<PooledBuffer>,
    ) -> io::Result<bool> {
        let events = self.alarm.take_events(&self.signal);
        let now = Instant::now();
        let mut progress = match &mut self.phase {
            Phase::Established { server, written } => written.advanced(
                events,
                || self.client.tls_write_progress(),
                || server.tls_write_progress(),
            ),
            _ => false,
        };
        // A timer tick may arrive after both the planned pause and a
        // short idle interval. No write was allowed during that wait.
        // Resume buffered data once before charging any new idle time.
        progress |= self.upload.wait.rate_due(now) || self.download.wait.rate_due(now);
        if !progress && now >= self.deadline {
            if matches!(&self.phase, Phase::Connecting(attempt) if attempt.started()) {
                self.backend.as_ref().unwrap().failure();
            }
            return Ok(false);
        }
        if !matches!(self.phase, Phase::Established { .. }) {
            if let Some(at) = self.retry_at.filter(|&at| now < at) {
                self.alarm.arm(at, &self.signal)?;
                return Ok(true);
            }
            match self.setup(route, ctx, events)? {
                Setup::Ready => progress = true,
                Setup::Closed => return Ok(false),
                Setup::Busy => {
                    self.client.set_interest(false, false);
                    let at = self.deadline.min(Instant::now() + Duration::from_millis(1));
                    self.retry_at = Some(at);
                    self.alarm.arm(at, &self.signal)?;
                    return Ok(true);
                }
                Setup::Yield => {
                    self.signal.notify(RESUME);
                    return Ok(true);
                }
                Setup::Pending => {
                    let at = match &self.phase {
                        Phase::Connecting(attempt) => attempt.deadline,
                        _ => self.deadline,
                    };
                    self.alarm.arm(at, &self.signal)?;
                    return Ok(true);
                }
            }
        }
        let Phase::Established { server, .. } = &mut self.phase else {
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
        let idle = Duration::from_millis(route.options.idle_timeout_ms);
        if progress {
            self.deadline = Instant::now() + idle;
        }
        let next = next_deadline(&mut self.deadline, idle, upload, download);
        self.alarm.arm(next, &self.signal)?;
        if upload == Wait::Yield || download == Wait::Yield {
            self.signal.notify(RESUME);
        }
        Ok(true)
    }
}

fn next_deadline(deadline: &mut Instant, idle: Duration, upload: Wait, download: Wait) -> Instant {
    // A deliberate pause can exceed the idle timeout at low rates. Give
    // each direction its idle allowance when it is permitted to write again.
    let mut resume: Option<Instant> = None;
    for wait in [upload, download] {
        if let Wait::Rate(at) = wait {
            *deadline = (*deadline).max(at + idle);
            resume = Some(resume.map_or(at, |other| other.min(at)));
        }
    }
    resume.unwrap_or(*deadline)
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
    rate: Option<Box<Rate>>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Wait {
    Read,
    Write,
    Flush,
    Rate(Instant),
    #[default]
    Yield,
    Finished,
}

impl Wait {
    fn rate_due(self, now: Instant) -> bool {
        matches!(self, Self::Rate(at) if now >= at)
    }
}

impl Pipe {
    fn new(bytes_per_second: u64) -> Self {
        Self {
            rate: Rate::new(bytes_per_second),
            ..Default::default()
        }
    }

    fn ready(&self, events: u8, source: u8, dest: u8) -> bool {
        match self.wait {
            Wait::Read => events & source != 0,
            Wait::Write | Wait::Flush => events & dest != 0,
            Wait::Rate(_) => self.wait.rate_due(Instant::now()),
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
        if self.wait == Wait::Flush {
            return self.flush_notify(dest, progress);
        }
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
            *progress = true;
            if dest.is_tls() {
                dest.send_close_notify();
                self.wait = Wait::Flush;
                return self.flush_notify(dest, progress);
            }
            dest.shutdown_write()?;
        }
        Ok(())
    }

    // TLS output is flushed by Core, not by application writes. Keep the
    // socket alive until application bytes and close_notify are on the wire.
    fn flush_notify(&mut self, dest: &mut Connection, progress: &mut bool) -> io::Result<()> {
        match dest.flush() {
            Ok(()) => {
                self.wait = Wait::Finished;
                *progress = true;
                Ok(())
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(()),
            Err(error) => Err(error),
        }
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
            if budget == 0 {
                break;
            }
            if let Some(chunk) = &mut self.pending {
                let mut len = (chunk.end - chunk.start).min(budget);
                if let Some(rate) = &mut self.rate {
                    len = match rate.available(Instant::now(), len) {
                        Ok(n) => n,
                        Err(at) => return Ok(Wait::Rate(at)),
                    };
                }
                match dest.write(&chunk.buffer[chunk.start..chunk.start + len]) {
                    Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                    Ok(n) => {
                        *progress = true;
                        budget -= n;
                        if let Some(rate) = &mut self.rate {
                            rate.consume(n);
                        }
                        chunk.start += n;
                        if chunk.start == chunk.end {
                            // The ClientHello wire image can have a different
                            // size class than this listener's normal buffer.
                            let buffer = self.pending.take().unwrap().buffer;
                            if buffer.len() == scratch.bytes.next_power_of_two() {
                                *scratch.spare = Some(buffer);
                            }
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
            let buf = scratch
                .spare
                .get_or_insert_with(|| scratch.pool.acquire(scratch.bytes.next_power_of_two()));
            let requested = scratch.bytes.min(budget);
            match source.read(&mut buf[..requested]) {
                Ok(0) => return Ok(Wait::Finished),
                Ok(n) => {
                    *progress = true;
                    drained = n < requested && can_park(source);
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
