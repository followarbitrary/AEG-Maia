//! Worker-private TCP proxy. One ready entry covers both endpoints and the
//! current connect/idle timer. No idle connection scans or per-stream threads.

use crate::balance::{Pool, Selection};
use crate::config::{TcpOptions, TcpRoute};
use aeg_maia::memory::{BufferPool, PooledBuffer};
use aeg_maia::module::WorkerContext;
use aeg_maia::net::{
    AcceptedConnection, ConnectOptions, ConnectRequest, Connecting, Connection, Connector,
};
use aeg_maia::timer::{TimerId, TimerService};
use std::collections::{HashMap, VecDeque};
use std::io::{self, Read, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Wake;
use std::time::{Duration, Instant};

const BATCH: usize = 64;
const BYTES_PER_DIRECTION: usize = 64 * 1024;
const CALLS_PER_DIRECTION: usize = 32;

type Ready = Arc<Mutex<VecDeque<u64>>>;

struct Signal {
    id: u64,
    ready: Ready,
    queued: AtomicBool,
}

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !self.queued.swap(true, Ordering::AcqRel) {
            self.ready
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push_back(self.id);
        }
    }
}

struct Route {
    options: TcpOptions,
    pool: Pool,
    live: usize,
    scratch: Option<PooledBuffer>,
}

pub(crate) struct Tcp {
    listeners: HashMap<String, usize>,
    routes: Vec<Route>,
    sessions: HashMap<u64, Session>,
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
                scratch: None,
            });
        }
        Self {
            listeners,
            routes: entries,
            sessions: HashMap::new(),
            next_id: 0,
            ready: Ready::default(),
        }
    }

    pub(crate) fn accept(
        &mut self,
        listener: &str,
        client: AcceptedConnection,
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
            queued: AtomicBool::new(false),
        });
        // Wait for a backend even on server-first protocols. Leave the client
        // disarmed and its bytes in the kernel throughout establishment.
        signal.wake_by_ref();
        self.sessions.insert(
            id,
            Session {
                route: index,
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
            session.signal.queued.store(false, Ordering::Release);
            let route = &mut self.routes[session.route];
            if !matches!(session.advance(route, ctx), Ok(true)) {
                route.live -= 1;
                self.sessions.remove(id);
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
    fn arm(&mut self, deadline: Instant, signal: &Arc<Signal>) -> io::Result<()> {
        if let Some((id, _)) = self.current {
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
            .schedule_at(deadline, move |_| wake.wake_by_ref())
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
    signal: Arc<Signal>,
    backend: Selection,
    client: Connection,
    upstream: Upstream,
    upload: Pipe,
    download: Pipe,
    alarm: Alarm,
}

impl Session {
    fn establish(
        &mut self,
        connector: &Connector,
        options: TcpOptions,
    ) -> io::Result<Option<Connection>> {
        if matches!(self.upstream, Upstream::New) {
            let options = ConnectOptions::new(Duration::from_millis(options.connect_timeout_ms))?
                .with_tcp_nodelay(true);
            let request = ConnectRequest::new(self.backend.endpoint(), options);
            self.upstream = Upstream::Connecting(connector.connect(request)?);
        }
        let Upstream::Connecting(attempt) = &mut self.upstream else {
            unreachable!()
        };
        let connected = attempt.poll()?;
        if connected.is_none() {
            let deadline = attempt.watch_io(self.signal.clone().into())?;
            self.alarm.arm(deadline, &self.signal)?;
        }
        Ok(connected)
    }

    fn advance(&mut self, route: &mut Route, ctx: &WorkerContext) -> io::Result<bool> {
        let mut progress = false;
        if matches!(self.upstream, Upstream::Established(_)) {
            if self
                .alarm
                .current
                .is_some_and(|(_, deadline)| Instant::now() >= deadline)
            {
                return Ok(false);
            }
        } else {
            match self.establish(&ctx.connector, route.options) {
                Ok(None) => return Ok(true),
                Ok(Some(mut socket)) => {
                    self.client.watch_io(self.signal.clone().into());
                    socket.watch_io(self.signal.clone().into());
                    self.upstream = Upstream::Established(socket);
                    progress = true;
                }
                // Never fail over after establishment. Neither direction is
                // safe to replay, even if the client has sent no bytes yet.
                Err(_) if self.backend.retry(&mut route.pool) => {
                    self.upstream = Upstream::New;
                    self.signal.wake_by_ref();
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
            spare: &mut route.scratch,
        };
        let upload = self
            .upload
            .pump(&mut self.client, server, &mut scratch, &mut progress)?;
        let download = self
            .download
            .pump(server, &mut self.client, &mut scratch, &mut progress)?;
        if upload == Wait::Finished && download == Wait::Finished {
            return Ok(false);
        }
        self.client
            .set_interest(upload == Wait::Read, download == Wait::Write);
        server.set_interest(download == Wait::Read, upload == Wait::Write);
        if progress {
            let deadline = Instant::now() + Duration::from_millis(route.options.idle_timeout_ms);
            self.alarm.arm(deadline, &self.signal)?;
        }
        if upload == Wait::Yield || download == Wait::Yield {
            self.signal.wake_by_ref();
        }
        Ok(true)
    }
}

// A listener shares a scratch allocation among its ready streams. Each
// direction keeps at most one buffer, only when its write has not completed.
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
    finished: bool,
}

#[derive(Debug, PartialEq, Eq)]
enum Wait {
    Read,
    Write,
    Yield,
    Finished,
}

impl Pipe {
    fn pump(
        &mut self,
        source: &mut Connection,
        dest: &mut Connection,
        scratch: &mut Scratch<'_>,
        progress: &mut bool,
    ) -> io::Result<Wait> {
        if self.finished {
            return Ok(Wait::Finished);
        }
        let wait = self.copy(source, dest, scratch, progress)?;
        if wait == Wait::Finished {
            // EOF is only consumed after all preceding bytes were sent.
            // FIN in this direction leaves the reverse pipe active.
            dest.shutdown_write()?;
            self.finished = true;
            *progress = true;
        }
        Ok(wait)
    }

    fn copy(
        &mut self,
        source: &mut impl Read,
        dest: &mut impl Write,
        scratch: &mut Scratch<'_>,
        progress: &mut bool,
    ) -> io::Result<Wait> {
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
                .get_or_insert_with(|| scratch.pool.acquire(scratch.bytes));
            match source.read(&mut buf[..scratch.bytes.min(budget)]) {
                Ok(0) => return Ok(Wait::Finished),
                Ok(n) => {
                    *progress = true;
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
