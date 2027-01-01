use super::super::handshake::tests::{ALPN, endpoints};
use super::super::{Action, Application, Budget, Config, Context, Input, Output, Service, varint};
use super::*;
use crate::net::TlsHandshakeInfo;
use std::cell::Cell;
use std::rc::Rc;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::task::{Wake, Waker};
use std::time::{Duration, Instant};

// The transport and each upload hold independent reservations in one pool.
struct Reservation {
    free: Rc<Cell<usize>>,
    held: usize,
    busy: Cell<bool>,
    attempts: Cell<usize>,
}

impl Reservation {
    fn new(limit: usize) -> Self {
        Self {
            free: Rc::new(Cell::new(limit)),
            held: 0,
            busy: Cell::default(),
            attempts: Cell::default(),
        }
    }

    fn child(&self) -> Self {
        Self {
            free: self.free.clone(),
            held: 0,
            busy: Cell::default(),
            attempts: Cell::default(),
        }
    }
}

impl Budget for Reservation {
    fn buffer_limit(&self) -> usize {
        self.free.get() + self.held
    }

    fn retain(&mut self, bytes: usize) -> bool {
        let Some(free) = self.buffer_limit().checked_sub(bytes) else {
            return false;
        };
        self.free.set(free);
        self.held = bytes;
        true
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.free.set(self.buffer_limit());
    }
}

// A one-byte command either uploads a byte string or starts a long download.
// A one-byte reply precedes download batches so the initial turn exercises
// the same queue and credit checks as later application writes.
const UPLOAD: u8 = b'U';
const SINK: u8 = b'S';
const FEEDBACK: u8 = b'F';
const WAIT_FOR_CONTROL: u8 = b'W';
const PAUSING_UPLOAD: u8 = b'P';
const DOWNLOAD: u8 = b'D';
const BRIEF: u8 = b'B';
const CONTROL_STOPPED: u64 = 42;
const READ_QUANTUM: usize = 6400;
struct TestApp {
    initial_write: bool,
}

#[derive(Default)]
struct UniOutput {
    shutting_down: bool,
    instructions: Vec<u8>,
    feedback: Vec<u8>,
    observed: usize,
    abandoned: Vec<u64>,
}

struct Transfer {
    id: u64,
    command: Option<u8>,
    budget: Reservation,
    upload: Vec<u8>,
    remaining: usize,
    polls: usize,
    wake: Option<Waker>,
    deadline: Option<Instant>,
    waiting: bool,
    first_grant: usize,
    first_reply_credit: usize,
}

impl Application for TestApp {
    type Budget = Reservation;
    type Event = (u64, usize);
    type Session = UniOutput;
    const EXTRA_UNI_STREAMS: u64 = 2;
    type Uni = ();
    type Bidi = Transfer;

    fn start(&self, _: &mut Self::Session) -> Option<Vec<u8>> {
        Some(vec![b'C'])
    }

    fn shutdown(session: &mut Self::Session) {
        session.shutting_down = true;
    }

    fn draining(session: &Self::Session) -> bool {
        session.shutting_down
    }

    fn batch_uni(id: u64) -> bool {
        id == 11
    }

    fn take_uni(session: &mut Self::Session, id: u64) -> Vec<u8> {
        match id {
            7 => std::mem::take(&mut session.instructions),
            11 => std::mem::take(&mut session.feedback),
            _ => unreachable!(),
        }
    }

    fn reset_uni(stream: Option<&()>) -> Result<(), u64> {
        stream.copied().ok_or(CONTROL_STOPPED)
    }

    fn on_stream(&self, session: &mut UniOutput, _: Instant) -> Result<(), u64> {
        session.observed += 1;
        Ok(())
    }

    fn abandon_bidi(session: &mut UniOutput, id: u64) {
        session.abandoned.push(id);
    }

    fn try_open(
        &self,
        budget: &Reservation,
        id: u64,
        now: Instant,
    ) -> std::task::Poll<Option<Transfer>> {
        if budget.busy.get() {
            budget.attempts.set(budget.attempts.get() + 1);
            return std::task::Poll::Pending;
        }
        std::task::Poll::Ready(self.open(budget, id, now))
    }

    fn open(&self, budget: &Reservation, id: u64, _: Instant) -> Option<Transfer> {
        budget.attempts.set(budget.attempts.get() + 1);
        if budget.busy.get() || budget.free.get() == 0 {
            return None;
        }
        Some(Transfer {
            id,
            command: None,
            budget: budget.child(),
            upload: Vec::new(),
            remaining: 0,
            polls: 0,
            wake: None,
            deadline: None,
            waiting: false,
            first_grant: 0,
            first_reply_credit: 0,
        })
    }

    fn wants_initial_write(&self) -> bool {
        self.initial_write
    }

    fn receive_blocked(stream: &Transfer) -> bool {
        stream.waiting
    }

    fn wants_write(stream: &Transfer) -> bool {
        stream.remaining > 0
    }

    fn take_buffered_fin(stream: &mut Transfer, limit: usize) -> Option<VecDeque<u8>> {
        if stream.command == Some(BRIEF) && limit >= stream.remaining {
            let n = std::mem::take(&mut stream.remaining);
            return Some(vec![7; n].into());
        }
        None
    }

    fn poll(
        session: &mut Self::Session,
        stream: &mut Transfer,
        input: &mut Input<'_>,
        output: &mut Output,
        ctx: &mut Context<'_, Self>,
    ) -> Result<Action, u64> {
        stream.polls += 1;
        if stream.polls == 1 {
            stream.first_grant = ctx.allowance;
            stream.first_reply_credit = ctx.reply_credit;
        }
        stream.wake = Some(ctx.waker.clone());
        if let Some(at) = stream.deadline {
            ctx.wake_at(at);
        }
        if stream.waiting {
            return Ok(Action::Continue);
        }
        if output.finish && stream.command != Some(UPLOAD) {
            return Ok(Action::Continue);
        }
        if stream.command.is_none() {
            let Some(&command) = input.available().first() else {
                return Ok(Action::Continue);
            };
            input.consume(1);
            stream.command = Some(command);
            if command == BRIEF {
                input.consume(input.available().len());
                // Charge application storage only after the input is lent to poll.
                assert!(stream.budget.retain(stream.remaining));
                stream.remaining = 4;
                output.data.push_back(b'K');
                return Ok(Action::StopReceiving);
            }
            if command == DOWNLOAD {
                stream.remaining = 1 << 20;
                output.data.push_back(b'K');
                return Ok(Action::Continue);
            }
            if command == FEEDBACK {
                session.feedback.push(stream.id as u8);
                output.data.push_back(b'K');
                output.finish = true;
                return Ok(Action::StopReceiving);
            }
            if command == WAIT_FOR_CONTROL {
                session.instructions = b"control".to_vec();
                output.data.resize(232, 1);
                stream.waiting = true;
                stream.command = Some(SINK);
            } else {
                assert!(matches!(command, UPLOAD | PAUSING_UPLOAD | SINK));
            }
        }
        if stream.command == Some(SINK) {
            input.consume(input.available().len());
        } else if matches!(stream.command, Some(DOWNLOAD | BRIEF)) {
            if ctx.allowance > 0 {
                assert!(output.data.is_empty());
                let n = ctx.allowance.min(stream.remaining);
                output.data.resize(n, 7);
                stream.remaining -= n;
                output.finish = stream.remaining == 0;
            }
        } else {
            let n = if stream.command == Some(PAUSING_UPLOAD) {
                input.available().len().min(READ_QUANTUM)
            } else {
                input.available().len()
            };
            stream.upload.reserve_exact(n);
            stream.upload.extend_from_slice(&input.available()[..n]);
            input.consume(n);
            assert!(stream.budget.retain(stream.upload.capacity()));
            if input.finished() {
                ctx.events.push((stream.id, stream.upload.len()));
                stream.upload = Vec::new();
                assert!(stream.budget.retain(0));
                if !output.finish {
                    output.data.push_back(b'K');
                    output.finish = true;
                }
            } else if !input.available().is_empty() {
                ctx.waker.wake_by_ref();
            }
        }
        Ok(Action::Continue)
    }
}

fn service() -> Service<TestApp> {
    Service {
        rotating_queues: false,
        config: Config {
            max_connections: 16,
            handshake_timeout_ms: 5000,
            idle_timeout_ms: 15000,
            keep_alive_timeout_ms: 15000,
            drain_timeout_ms: 30000,
            max_bidi_total: 0,
        },
        app: TestApp {
            initial_write: true,
        },
        tls: endpoints(ALPN, b"").0,
    }
}

fn request() -> (Flows<TestApp>, Space) {
    let mut flows = Flows::new(100, false);
    let mut space = Space::default();
    flows
        .open(
            0,
            &Peer::default(),
            &Reservation::new(1 << 20),
            &service(),
            Instant::now(),
            &mut space,
        )
        .unwrap();
    (flows, space)
}

#[test]
fn stream_history_only_retains_skipped_ordinals() {
    let mut ids = StreamIds::default();
    assert!(ids.first_use(99));
    for i in 100..100_000 {
        assert!(ids.first_use(i));
    }
    assert_eq!(ids.holes.len(), 99);
    for i in (0..99).rev() {
        assert!(ids.first_use(i));
        assert!(!ids.first_use(i));
    }
    assert!(ids.holes.is_empty());
    assert!(!ids.first_use(9999));
}

#[test]
fn stop_sending_releases_gaps_and_waits_for_final_size_before_granting_credit() {
    let (mut flows, mut space) = request();
    flows.receive(0, 42, b"hello", false).unwrap();
    flows.cancel(&mut space, 0, None).unwrap();
    assert_eq!(flows.buffered, 0);
    assert_eq!(
        (flows.consumed, flows.rx_total, flows.max_bidi),
        (47, 47, 100)
    );
    flows.receive(0, 50, b"world", false).unwrap();
    flows.receive(0, 42, b"hello", false).unwrap();
    assert_eq!((flows.consumed, flows.rx_total), (55, 55));
    assert_eq!(
        flows.cancel(&mut space, 0, Some(54)),
        Err(Close::Transport(6))
    );
    flows.cancel(&mut space, 0, Some(60)).unwrap();
    assert_eq!(
        (flows.consumed, flows.rx_total, flows.max_bidi),
        (60, 60, 101)
    );
    assert!(flows.open.is_empty());
}

#[test]
fn reset_after_early_reply_does_not_cancel_response() {
    let (mut flows, mut space) = request();
    let flow = flows.open.get_mut(&0).unwrap();
    flow.stopped = true;
    flow.tx.output.data.extend(b"response");
    flows.buffered += flow.tx.output.data.capacity();
    flows.cancel(&mut space, 0, Some(12)).unwrap();
    assert_eq!(flows.open[&0].tx.output.data.len(), 8);
    assert_eq!(flows.consumed, 12);
    assert!(space.queue.is_empty());
    flows.retire(&mut space, 0, None);
    assert_eq!(flows.consumed, 12);
    assert_eq!(flows.max_bidi, 101);
}

#[test]
fn invalid_sender_direction_and_flow_limit_errors_are_distinct() {
    let (mut flows, mut space) = request();
    assert_eq!(flows.credit(2, 1), Err(5));
    assert_eq!(flows.credit(1, 1), Err(5));
    assert_eq!(flows.cancel(&mut space, 3, None), Err(Close::Transport(5)));
    flows.start(
        &Peer::default(),
        &TestApp {
            initial_write: true,
        },
    );
    assert_eq!(
        flows.cancel(&mut space, 3, None),
        Err(Close::Application(CONTROL_STOPPED))
    );
    assert_eq!(
        flows.cancel(&mut space, 3, Some(0)),
        Err(Close::Transport(5))
    );
    assert_eq!(flows.cancel(&mut space, 2, None), Err(Close::Transport(5)));
    assert_eq!(flows.receive(0, WINDOW, b"x", false), Err(3));
    assert_eq!(
        flows.cancel(&mut space, 0, Some(WINDOW + 1)),
        Err(Close::Transport(3))
    );
    flows.rx_limit = 20;
    assert_eq!(flows.receive(0, 20, b"x", false), Err(3));
}

#[derive(Default)]
struct Wakes(AtomicUsize);
impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

struct Session {
    flows: Flows<TestApp>,
    space: Space,
    peer: Peer,
    service: Service<TestApp>,
    lease: Reservation,
    start: Instant,
    uploads: Vec<(u64, usize)>,
    next_wake: Option<Instant>,
    window: usize,
    #[cfg(target_os = "linux")]
    pacing: UploadPacing,
    wakes: Arc<Wakes>,
}

impl Session {
    fn new(budget: usize) -> Self {
        Self::with_stream_limit(budget, 100)
    }

    fn with_stream_limit(budget: usize, streams: usize) -> Self {
        Self::with_windows(budget, streams, false)
    }

    fn with_windows(budget: usize, streams: usize, small_bidi_window: bool) -> Self {
        let service = service();
        let peer = Peer {
            max_data: 1 << 24,
            bidi_data: 1 << 20,
            uni_data: 4096,
            uni_streams: 3,
            ..Default::default()
        };
        let mut flows = Flows::new(streams, small_bidi_window);
        flows.start(&peer, &service.app);
        Self {
            flows,
            space: Space::default(),
            peer,
            service,
            lease: Reservation::new(budget),
            start: Instant::now(),
            uploads: vec![],
            next_wake: None,
            window: 256 * 1024,
            #[cfg(target_os = "linux")]
            pacing: UploadPacing::default(),
            wakes: Arc::default(),
        }
    }

    fn open(&mut self, id: u64) -> Result<(), Close> {
        self.flows.open(
            id,
            &self.peer,
            &self.lease,
            &self.service,
            self.start,
            &mut self.space,
        )
    }

    fn begin(&mut self, id: u64, command: u8) -> u64 {
        self.open(id).unwrap();
        self.flows
            .receive(id, 0, &[command], command == DOWNLOAD)
            .unwrap();
        self.check_budget();
        1
    }

    fn check_budget(&mut self) {
        let pending = self
            .flows
            .pending_bidi
            .as_ref()
            .map_or(0, |c| c.frame.capacity());
        let actual = self.flows.open.values().map(Flow::buffered).sum::<usize>() + pending;
        assert_eq!(actual, self.flows.buffered, "incremental stream capacity");
        let total = actual + self.space.buffered();
        assert!(
            self.flows.retain(&mut self.lease, self.space.buffered()),
            "{total} transport bytes exceed worker budget"
        );
        assert_eq!(self.lease.held, self.flows.buffered + self.space.buffered());
        assert_eq!(
            self.flows.buffered,
            self.flows.open.values().map(Flow::buffered).sum::<usize>() + pending
        );
    }

    fn tick(&mut self, ms: u64) -> usize {
        // A connection has one stable worker signal for the lifetime of
        // its stream registrations. Count notifications from this turn.
        self.wakes.0.store(0, Ordering::Relaxed);
        let now = self.start + Duration::from_millis(ms);
        let mut ctx = Context {
            app: &self.service.app,
            allowance: 0,
            reply_credit: 0,
            tls: &Arc::new(TlsHandshakeInfo {
                client_cert_sha256: None,
                server_name: None,
                negotiated_alpn: Some(ALPN.to_vec()),
                client_hello: None,
                protocol_version: Some(0x304),
                cipher_suite: Some(0x1301),
                resumed: false,
            }),
            events: &mut self.uploads,
            now,
            next: Some(now + Duration::from_secs(60)),
            waker: &Waker::from(self.wakes.clone()),
        };
        // These flow-only turns model a continuously scheduled endpoint.
        #[cfg(target_os = "linux")]
        let defer_uploads = self.pacing.on_turn(ctx.now);
        self.flows
            .tick(
                &mut self.space,
                &self.peer,
                &mut ctx,
                &mut self.lease,
                0,
                PathLimits {
                    send: self.window,
                    rtt: Duration::from_millis(50),
                    #[cfg(target_os = "linux")]
                    defer_uploads,
                },
            )
            .unwrap();
        self.next_wake = ctx.next;
        self.check_budget();
        self.wakes.0.load(Ordering::Relaxed)
    }

    // Model immediate delivery without a network, retaining actual STREAM frame sizes.
    fn delivered(&mut self) -> Vec<(u64, usize)> {
        let mut frames = Vec::new();
        while let Some(frame) = self.space.queue.pop_front() {
            if let Some(id) = frame.single() {
                let mut input = &frame.data[1..];
                assert_eq!(varint(&mut input), Some(id));
                varint(&mut input).unwrap();
                assert_eq!(varint(&mut input).unwrap() as usize, input.len());
                frames.push((id, input.len()));
                self.flows.acknowledge(id, frame.data.len());
            }
        }
        self.check_budget();
        frames
    }
}

#[test]
fn upload_budget_is_independent_of_packet_batching() {
    for batch in [1, 8] {
        let mut s = Session::new(12500);
        let mut offset = s.begin(0, UPLOAD);
        s.tick(0);
        s.delivered();
        for i in 1..=8 {
            let data = [1; 1000];
            s.flows.receive(0, offset, &data, i == 8).unwrap();
            offset += data.len() as u64;
            s.check_budget();
            if i % batch == 0 {
                s.tick(i);
            }
        }
        assert_eq!(s.uploads, [(0, 8000)], "batch={batch}");
    }
}

#[test]
fn coalescing_waits_for_an_earned_credit_and_batches_it_until_the_first_deadline() {
    let mut s = Session::new(1 << 20);
    let deadline = s.start + Duration::from_micros(1300);
    for id in [0, 4, 8] {
        let offset = s.begin(id, UPLOAD);
        s.flows.receive(id, offset, &[], true).unwrap();
        s.tick(0);
        let grant = s.transfer(id).first_grant;
        assert_eq!(grant > 0, id != 0);
        assert!(s.space.queue.iter().all(|frame| frame.data[0] != 0x12));
        s.delivered();
        s.start += Duration::from_micros(300);
    }
    s.tick(0);
    assert_eq!(s.flows.max_bidi, 100);
    assert_eq!(s.next_wake, Some(deadline));
    assert_eq!(s.open(400), Err(Close::Transport(4)));
    // With no further peer input a single cumulative MAX_STREAMS still
    // goes out. The timer is not postponed by the second and third ACK.
    s.tick(1);
    assert_eq!(s.space.queue.len(), 1);
    let mut data = &s.space.queue[0].data[..];
    assert_eq!(varint(&mut data), Some(0x12));
    assert_eq!(varint(&mut data), Some(103));
    assert!(data.is_empty());
    assert_eq!(s.flows.max_bidi, 103);
    s.delivered();
    s.tick(2);
    assert!(s.space.queue.is_empty());
    assert!(s.flows.pending_bidi.is_none());
    s.begin(400, DOWNLOAD);
}

#[test]
fn earned_stream_credit_batches_without_granting_an_early_write() {
    let mut s = Session::new(1 << 20);
    s.service.app.initial_write = false;
    for id in [0, 4, 8] {
        let offset = s.begin(id, UPLOAD);
        s.flows.receive(id, offset, &[], true).unwrap();
        s.tick(0);
        assert_eq!(s.transfer(id).first_grant, 0);
        assert!(s.space.queue.iter().all(|frame| frame.data[0] != 0x12));
        s.delivered();
    }
    s.tick(0);
    assert_eq!(s.flows.max_bidi, 100);
    assert_eq!(s.next_wake, Some(s.start + STREAM_CREDIT_DELAY));
    s.tick(1);
    assert_eq!(s.space.queue.len(), 1);
    let mut data = &s.space.queue[0].data[..];
    assert_eq!(varint(&mut data), Some(0x12));
    assert_eq!(varint(&mut data), Some(103));
    assert!(data.is_empty());
}

#[test]
fn busy_stream_credit_has_a_fixed_deadline_and_yields_to_pressure() {
    let busy = |limit, initial_write| {
        let mut s = Session::with_stream_limit(1 << 20, limit);
        s.service.app.initial_write = initial_write;
        for id in [0, 4, 8, 12] {
            let offset = s.begin(id, UPLOAD);
            s.flows.receive(id, offset, &[], true).unwrap();
            s.tick(0);
            s.delivered();
        }
        s.tick(0);
        s
    };
    let mut s = busy(128, false);
    let deadline = s.start + Duration::from_millis(4);
    s.tick(1);
    assert_eq!(s.next_wake, Some(deadline));
    let offset = s.begin(16, UPLOAD);
    s.flows.receive(16, offset, &[], true).unwrap();
    s.tick(2);
    s.delivered();
    s.tick(3);
    assert_eq!(s.next_wake, Some(deadline));
    assert_eq!(s.flows.max_bidi, 128);
    s.tick(4);
    assert_eq!(s.flows.max_bidi, 133);
    assert_eq!(s.space.queue.len(), 1);
    s.delivered();
    s.tick(5);
    assert!(s.space.queue.is_empty());

    // Exactly three quarters left restores the original deadline. Its
    // expiry is measured from the first grant, not from this new stream.
    let mut s = busy(64, false);
    s.tick(1);
    assert_eq!(s.flows.max_bidi, 64);
    s.begin(4 * 15, UPLOAD);
    s.tick(2);
    assert_eq!(s.flows.max_bidi, 68);
    s.delivered();
    s.tick(4);
    assert!(s.space.queue.iter().all(|f| f.data[0] != 0x12));

    let mut s = busy(64, false);
    s.tick(1);
    assert!(s.flows.pending_bidi.is_some());
    s.flows.drain();
    assert!(s.flows.pending_bidi.is_none());
    s.check_budget();
    s.tick(4);
    assert_eq!(s.flows.max_bidi, 64);
    assert!(s.space.queue.iter().all(|f| f.data[0] != 0x12));

    let mut s = busy(128, false);
    s.begin(4 * 63, UPLOAD);
    s.tick(0);
    assert_eq!(s.flows.max_bidi, 132);
    for (limit, initial_write) in [(128, true), (32, false)] {
        let mut s = busy(limit, initial_write);
        s.tick(1);
        assert_eq!(s.flows.max_bidi, limit as u64 + 4);
    }
}

#[test]
fn pending_stream_credit_fits_even_when_another_download_fills_the_budget() {
    let mut s = Session::new(512);
    let offset = s.begin(0, UPLOAD);
    s.flows.receive(0, offset, &[], true).unwrap();
    s.tick(0);
    s.delivered();

    // The download can fill the remaining space before the update is due.
    // Keep its frames unacknowledged across the credit deadline.
    s.begin(4, DOWNLOAD);
    s.tick(0);
    s.tick(0);
    assert!(s.flows.pending_bidi.is_some());
    assert!(s.space.queue.iter().any(|f| f.single() == Some(4)));
    assert_eq!(s.lease.held, 512);
    s.tick(1);
    assert_eq!(s.flows.max_bidi, 101);
    assert!(s.space.queue.iter().any(|f| f.data[0] == 0x12));
    assert_eq!(s.lease.held, 512);
    s.delivered();
    assert_eq!(s.lease.held, 0);
}

#[test]
fn scarce_stream_credit_is_replenished_without_waiting_for_a_timer() {
    for limit in [1, 2, 128, 1024] {
        let mut s = Session::with_stream_limit(1 << 20, limit);
        let blocked = 4 * limit as u64;
        // The last permitted stream implicitly opens all lower ordinals.
        let offset = s.begin(blocked - 4, UPLOAD);
        assert_eq!(s.open(blocked), Err(Close::Transport(4)));
        s.flows.receive(blocked - 4, offset, &[], true).unwrap();
        s.tick(0);
        s.delivered();
        s.tick(0);
        assert_eq!(s.space.queue.len(), 1);
        let mut data = &s.space.queue[0].data[..];
        assert_eq!(varint(&mut data), Some(0x12));
        assert_eq!(varint(&mut data), Some(limit as u64 + 1));
        assert!(s.flows.pending_bidi.is_none());
        s.begin(blocked, UPLOAD);
        assert_eq!(s.open(blocked + 4), Err(Close::Transport(4)));
    }
}

#[test]
fn stream_credit_batching_uses_half_the_configured_window() {
    let mut s = Session::with_stream_limit(1 << 20, 8);
    let offset = s.begin(0, UPLOAD);
    s.flows.receive(0, offset, &[], true).unwrap();
    s.tick(0);
    s.delivered();
    s.tick(0);
    assert!(s.flows.pending_bidi.is_some());
    assert_eq!(s.flows.max_bidi, 8);

    s.begin(12, UPLOAD);
    s.tick(0);
    assert!(s.flows.pending_bidi.is_none());
    assert_eq!(s.flows.max_bidi, 9);
}

#[test]
fn reset_publishes_pending_credit_once_even_when_the_old_timer_fires() {
    let mut s = Session::new(1 << 20);
    let offset = s.begin(0, UPLOAD);
    s.flows.receive(0, offset, &[], true).unwrap();
    s.tick(0);
    s.delivered();
    s.tick(0);
    assert!(s.flows.pending_bidi.is_some());

    let offset = s.begin(4, UPLOAD);
    s.flows.cancel(&mut s.space, 4, Some(offset)).unwrap();
    assert!(s.flows.pending_bidi.is_none());
    assert_eq!(s.flows.max_bidi, 102);
    let mut grants = s.space.queue.iter().filter(|f| f.data[0] == 0x12);
    let mut data = &grants.next().unwrap().data[1..];
    assert_eq!(varint(&mut data), Some(102));
    assert!(grants.next().is_none());
    s.delivered();
    s.tick(1);
    assert_eq!(s.flows.max_bidi, 102);
    assert!(s.space.queue.iter().all(|frame| frame.data[0] != 0x12));
}

#[test]
fn worker_shutdown_wakes_parked_streams_even_after_admission_stops() {
    let mut s = Session::new(1 << 20);
    s.begin(0, SINK);
    s.begin(4, SINK);
    s.tick(0);
    s.delivered();
    s.flows.drain();
    s.tick(1);
    assert!(!s.flows.session.shutting_down);
    assert_eq!(s.transfer(0).polls, 1);
    assert_eq!(s.transfer(4).polls, 1);

    s.flows.shutdown();
    s.tick(2);
    assert!(s.flows.session.shutting_down);
    assert_eq!(s.transfer(0).polls, 2);
    assert_eq!(s.transfer(4).polls, 2);
}

#[test]
fn draining_cancels_a_deferred_stream_grant() {
    let mut s = Session::new(1 << 20);
    let offset = s.begin(0, UPLOAD);
    s.flows.receive(0, offset, &[], true).unwrap();
    s.tick(0);
    s.delivered();
    s.tick(0);
    assert!(s.flows.pending_bidi.is_some());
    s.flows.drain();
    s.tick(1);
    assert_eq!(s.flows.max_bidi, 100);
    assert!(s.flows.pending_bidi.is_none());
    assert!(s.space.queue.iter().all(|frame| frame.data[0] != 0x12));
}

#[test]
fn initial_reply_gets_at_most_one_frame_of_available_credit() {
    let prepared = |budget| {
        let mut s = Session::new(budget);
        let offset = s.begin(0, UPLOAD);
        s.flows.receive(0, offset, &[], true).unwrap();
        s.tick(0);
        s.delivered();
        s
    };
    for (credit, expected) in [(0, 0), (210, 210), (5000, FRAME_BYTES)] {
        let mut s = prepared(1 << 20);
        s.peer.max_data = credit + s.flows.tx_total;
        s.begin(4, DOWNLOAD);
        s.tick(0);
        assert_eq!(s.transfer(4).first_grant, expected);
    }
    let mut s = prepared(512);
    s.begin(4, DOWNLOAD);
    s.tick(0);
    assert!(s.transfer(4).first_grant <= 512 - FRAME_OVERHEAD);
}

#[test]
fn short_reply_check_uses_final_size_not_remaining_bytes() {
    let mut s = Session::new(1 << 20);
    s.begin(0, DOWNLOAD);
    s.space.queue.push_back(Frame::stream(0, vec![1]));
    let tx = &mut s.flows.open.get_mut(&0).unwrap().tx;
    tx.offset = WRITE_QUANTUM as u64;
    tx.outstanding = 1;
    assert!(!s.flows.short_reply_pending(&s.space));
    s.flows.open.get_mut(&0).unwrap().tx.fin_queued = true;
    assert!(s.flows.short_reply_pending(&s.space));
    s.flows.open.get_mut(&0).unwrap().tx.offset += 1;
    assert!(!s.flows.short_reply_pending(&s.space));
    s.space.queue.pop_front();
    s.space.queue.push_back(vec![1].into());
    assert!(!s.flows.short_reply_pending(&s.space));
}

#[test]
fn buffered_reply_credit_is_limited_by_slots_and_both_flow_control_windows() {
    for (window, stream, connection, expected) in [
        (8192, 9000, 9000, WRITE_QUANTUM),
        (4096, 9000, 9000, 4096),
        (8192, 4200, 9000, 4200),
        (8192, 9000, 4300, 4300),
        (8192, 9000, 0, 0),
    ] {
        let mut s = Session::new(1 << 20);
        s.service.app.initial_write = false;
        s.tick(0);
        s.delivered();
        s.window = window;
        s.peer.bidi_data = stream;
        s.peer.max_data = s.flows.tx_total + connection;
        s.begin(0, DOWNLOAD);
        s.tick(1);
        assert_eq!(s.transfer(0).first_grant, 0);
        assert_eq!(s.transfer(0).first_reply_credit, expected);
    }
}

#[test]
fn buffered_reply_credit_requires_fin_and_an_empty_queue_on_that_stream() {
    let mut s = Session::new(1 << 20);
    s.tick(0);
    s.delivered();
    s.begin(0, UPLOAD);
    s.begin(4, DOWNLOAD);
    s.flows
        .open
        .get_mut(&4)
        .unwrap()
        .tx
        .output
        .data
        .push_back(0);
    s.flows.buffered += s.flows.open[&4].tx.output.data.capacity();
    s.tick(1);
    assert_eq!(s.transfer(0).first_reply_credit, 0);
    assert_eq!(s.transfer(4).first_reply_credit, 0);
}

#[test]
fn shared_request_credit_also_limits_deferred_and_rejected_final_sizes() {
    let mut s = Session::with_windows(1 << 20, 100, true);
    s.open(0).unwrap();
    s.lease.busy.set(true);
    s.open(4).unwrap();
    s.flows.drain();
    s.open(8).unwrap();
    s.open(2).unwrap();
    assert!(matches!(s.flows.open[&0].role, Role::Bidi(_)));
    assert!(matches!(s.flows.open[&4].role, Role::Admitting(_)));
    assert!(matches!(s.flows.open[&8].role, Role::Discard));
    assert_eq!(s.flows.rx_limit, CONNECTION_WINDOW);
    for (id, limit) in [
        (0, SHARED_WINDOW),
        (4, SHARED_WINDOW),
        (8, SHARED_WINDOW),
        (2, WINDOW),
    ] {
        s.flows.receive(id, limit - 1, b"x", false).unwrap();
        assert_eq!(s.flows.receive(id, limit, b"x", false), Err(3));
        assert_eq!(
            s.flows.cancel(&mut s.space, id, Some(limit + 1)),
            Err(Close::Transport(3))
        );
        s.flows.cancel(&mut s.space, id, Some(limit)).unwrap();
    }
}

#[test]
fn shared_upload_credit_grows_then_returns_to_its_own_floor() {
    let mut s = Session::with_windows(1 << 20, 100, true);
    let mut offset = s.begin(0, SINK);
    let mut other = s.lease.child();
    for turn in 1..=5 {
        if turn == 3 {
            // Enough to hold one real batch, without spare capacity for
            // another increase or a return to the dedicated queue default.
            assert!(other.retain(other.buffer_limit() - (SHARED_WINDOW * 3 / 2) as usize));
        }
        let len = if turn < 3 {
            SHARED_WINDOW / 2
        } else {
            SHARED_WINDOW
        };
        let old_limit = s.flows.open[&0].limit;
        s.flows
            .receive(0, offset, &vec![0; len as usize], false)
            .unwrap();
        offset += len;
        s.check_budget();
        s.tick(turn);
        s.delivered();
        let flow = &s.flows.open[&0];
        assert!(flow.limit >= old_limit);
        assert_eq!(
            flow.limit - offset,
            if turn == 2 {
                2 * SHARED_WINDOW
            } else {
                SHARED_WINDOW
            }
        );
        assert_eq!(flow.rx.consumed(), offset);
    }
}

#[test]
fn fast_consumption_grows_receive_credit_only_with_memory_headroom() {
    for (budget, interval, grow) in [
        (16 << 20, 1, true),
        (230 << 10, 1, false),
        (16 << 20, 500, false),
    ] {
        let mut s = Session::new(budget);
        let mut offset = s.begin(0, UPLOAD);
        for i in 1..=2 {
            let chunk = [7; WINDOW as usize / 2];
            s.flows.receive(0, offset, &chunk, false).unwrap();
            offset += chunk.len() as u64;
            s.check_budget();
            s.tick(i * interval);
            s.delivered();
        }
        assert_eq!(
            s.flows.open[&0].limit - offset,
            if grow { 2 * WINDOW } else { WINDOW }
        );
    }
}

#[test]
fn sustained_upload_grows_both_receive_windows_but_never_grants_unbounded_credit() {
    let mut s = Session::new(32 << 20);
    let mut offset = s.begin(0, SINK);
    for i in 1..=160 {
        let chunk = [7; WINDOW as usize / 2];
        s.flows.receive(0, offset, &chunk, false).unwrap();
        offset += chunk.len() as u64;
        s.check_budget();
        s.tick(i);
        s.delivered();
        assert!(s.flows.open[&0].limit - offset <= 1 << 20);
        assert!(s.flows.rx_limit - offset <= 2 << 20);
    }
    assert_eq!(s.flows.open[&0].limit - offset, 1 << 20);
    assert_eq!(s.flows.rx_limit - offset, 2 << 20);
}

#[test]
fn four_uploads_share_one_receive_window_and_tightening_memory_slows_refills() {
    let mut s = Session::new(16 << 20);
    let ids = [0, 4, 8, 12];
    for id in ids {
        s.begin(id, SINK);
    }
    let mut other = s.lease.child();
    let mut offset = 1;
    for i in 1..=48 {
        if i == 17 {
            // Four 1 MiB grants remain subject to a single 2 MiB MAX_DATA.
            for id in ids {
                assert_eq!(s.flows.open[&id].limit - offset, 1 << 20);
            }
            assert_eq!(s.flows.rx_limit - s.flows.consumed, 2 << 20);
            assert!(other.retain(other.buffer_limit() - (200 << 10)));
        }
        let previous = s.flows.rx_limit;
        let chunk = [7; WINDOW as usize / 2];
        for id in ids {
            s.flows.receive(id, offset, &chunk, false).unwrap();
            s.check_budget();
        }
        offset += chunk.len() as u64;
        s.tick(i);
        s.delivered();
        assert!(s.flows.rx_limit >= previous);
        assert!(s.flows.rx_limit - s.flows.consumed <= 2 << 20);
        assert_eq!(s.lease.held, 0, "window grants must not preallocate memory");
    }
    for id in ids {
        assert_eq!(s.flows.open[&id].limit - offset, WINDOW);
    }
    assert_eq!(s.flows.rx_limit - s.flows.consumed, CONNECTION_WINDOW);
}

#[test]
fn round_robin_shares_limited_credit_and_prioritizes_control() {
    let mut s = Session::new(1 << 20);
    s.peer.max_data = 4096;
    for id in [0, 4, 8, 12] {
        s.begin(id, DOWNLOAD);
    }
    s.tick(0);
    let heads = s.delivered();
    let mut totals = [0; 4];
    for ms in 1..=64 {
        s.tick(ms);
        for (id, len) in s.delivered() {
            totals[id as usize / 4] += len;
        }
        s.peer.max_data += 1024;
    }
    let header_bytes: usize = heads.iter().map(|(_, len)| len).sum();
    assert_eq!(
        totals.iter().sum::<usize>() + header_bytes,
        4096 + 63 * 1024
    );
    let spread = totals.iter().max().unwrap() - totals.iter().min().unwrap();
    assert!(spread <= 4096, "unfair delivery: {totals:?}");
    assert_eq!(
        heads[0].0, 3,
        "control stream must not wait for request credit"
    );
}

#[test]
fn wrapped_output_keeps_byte_order_offsets_and_fin_across_a_credit_stall() {
    let mut s = Session::new(1 << 20);
    let mut tx = SendBuffer {
        limit: 720,
        ..Default::default()
    };
    let body: Vec<_> = (0..1851).map(|i| (i % 251) as u8).collect();
    let mut data = VecDeque::with_capacity(2048);
    let skip = data.capacity() - 317;
    data.resize(skip, 0);
    data.push_back(body[0]);
    data.drain(..skip);
    data.extend(&body[1..]);
    assert_eq!(data.as_slices().0.len(), 317);
    tx.output = Output { data, finish: true };

    let mut sent = 0;
    tx.queue(4, &mut s.space, &mut sent, &s.peer, BATCH, 4096);
    assert_eq!(sent, 720);
    assert!(!tx.fin_queued);
    tx.limit = body.len() as u64;
    tx.queue(4, &mut s.space, &mut sent, &s.peer, BATCH, 4096);
    assert_eq!(sent, tx.limit);
    assert!(tx.fin_queued);
    assert_eq!(tx.output.data.capacity(), 0);
    let mut offset = 0;
    for n in [720, FRAME_BYTES, 107] {
        let frame = s.space.queue.pop_front().unwrap();
        let end = offset + n;
        assert_eq!(frame.data[0], if end == body.len() { 0x0f } else { 0x0e });
        let mut bytes = &frame.data[1..];
        assert_eq!(varint(&mut bytes), Some(4));
        assert_eq!(varint(&mut bytes), Some(offset as u64));
        assert_eq!(varint(&mut bytes), Some(n as u64));
        assert_eq!(bytes, &body[offset..end]);
        offset = end;
    }
    assert!(s.space.queue.is_empty());
}

#[test]
fn whole_stream_frame_reuses_the_reserved_envelope() {
    let s = Session::new(1 << 20);
    for (n, wrapped, finish) in [(4, false, true), (64, true, true), (1024, true, false)] {
        let budget = Output::queued_capacity(n);
        let mut data = VecDeque::with_capacity(budget);
        if wrapped {
            data.resize(budget - 1, 0);
            data.drain(..budget - 2);
        }
        let body: Vec<_> = (0..n).map(|i| (i % 251) as u8).collect();
        data.extend(body.iter().skip(data.len()));
        let (front, back) = data.as_slices();
        assert_eq!(!back.is_empty(), wrapped);
        let base = if wrapped { back } else { front }.as_ptr();
        let stream = (1 << 62) - 4;
        let offset = 1 << 31;
        let mut tx = SendBuffer {
            output: Output { data, finish },
            offset,
            limit: offset + n as u64,
            ..Default::default()
        };
        let mut sent = 0;
        let mut space = Space::default();
        assert!(
            tx.queue(stream, &mut space, &mut sent, &s.peer, 1, budget)
                .progress
        );
        let frame = space.queue.pop_front().unwrap();
        assert_eq!(frame.data.as_ptr(), base);
        assert_eq!(frame.data.capacity(), budget);
        assert_eq!(frame.data[0], if finish { 0x0f } else { 0x0e });
        let mut bytes = &frame.data[1..];
        assert_eq!(varint(&mut bytes), Some(stream));
        assert_eq!(varint(&mut bytes), Some(offset));
        assert_eq!(varint(&mut bytes), Some(n as u64));
        assert_eq!(bytes, body);
        assert_eq!(sent, n as u64);
        assert_eq!(tx.outstanding, frame.data.len());
        assert_eq!(tx.output.data.capacity(), 0);
    }
}

#[test]
fn pack_a_short_suffix_only_within_the_slot_credit_and_memory_grant() {
    let s = Session::new(1 << 20);
    for (length, slots, credit, expected) in [
        (4099, 8, 4099, vec![1024, 1024, 1024, 1027]),
        (4179, 5, 4179, vec![1024, 1024, 1043, 1088]),
        (4179, 4, 4179, vec![1024; 4]),
        (4179, 5, 4096, vec![1024; 4]),
        (4352, 5, 4352, vec![1088; 4]),
        (4353, 5, 4353, vec![1024, 1024, 1024, 1024, 257]),
        (
            MAX_PACKED_BYTES,
            2,
            MAX_PACKED_BYTES,
            vec![MAX_PACKED_BYTES],
        ),
        (
            MAX_PACKED_BYTES + 1,
            2,
            MAX_PACKED_BYTES + 1,
            vec![1024, MAX_PACKED_BYTES + 1 - 1024],
        ),
        (1027, 1, 1027, vec![1024]),
        (1027, 2, 1024, vec![1024]),
    ] {
        let mut space = Space::default();
        let mut sent = 0;
        let mut tx = SendBuffer {
            limit: credit as u64,
            ..Default::default()
        };
        let body: Vec<_> = (0..length).map(|i| (i % 251) as u8).collect();
        tx.output = Output {
            data: body.clone().into(),
            finish: true,
        };
        let short = tx.minimum_buffer() - 1;
        let stream = (1 << 62) - 4;
        let blocked = tx.queue(stream, &mut space, &mut sent, &s.peer, slots, short);
        assert!(blocked.waiting_for_memory && !blocked.progress);
        assert_eq!(sent, 0);
        let bytes = length + expected.len() * FRAME_OVERHEAD;
        tx.queue(stream, &mut space, &mut sent, &s.peer, slots, bytes);
        let mut offset = 0;
        for n in expected {
            let frame = space.queue.pop_front().unwrap();
            assert!(frame.data.len() <= super::super::connection::FRAME_LIMIT);
            assert_eq!(
                frame.data[0],
                if offset + n == length { 0x0f } else { 0x0e }
            );
            let mut data = &frame.data[1..];
            assert_eq!(varint(&mut data), Some(stream));
            assert_eq!(varint(&mut data), Some(offset as u64));
            assert_eq!(varint(&mut data), Some(n as u64));
            assert_eq!(data, &body[offset..offset + n]);
            offset += n;
        }
        assert_eq!(sent, offset as u64);
        assert_eq!(tx.fin_queued, offset == length);
        assert_eq!(tx.output.data, &body[offset..]);
        assert!(space.queue.is_empty());
    }
}

#[test]
fn full_write_quantum_requeues_without_an_ack_or_partial_frame() {
    let mut s = Session::new(1 << 20);
    s.begin(0, DOWNLOAD);
    s.tick(0);
    s.delivered();
    for ms in 1..=4 {
        assert!(s.tick(ms) > 0, "reader should be woken for the next batch");
        assert_eq!(s.delivered(), vec![(0, 1024); 8]);
    }
}

#[test]
fn window_expands_past_32_frames_but_remains_bounded_without_acknowledgments() {
    let mut s = Session::new(1 << 20);
    s.begin(0, DOWNLOAD);
    s.tick(0);
    s.delivered();
    s.window = 12_000;
    for ms in 1..=8 {
        s.tick(ms);
    }
    assert!((10..=12).contains(&s.space.queue.len()));
    s.window = 96 * 1024;
    for ms in 9..=40 {
        s.tick(ms);
    }
    assert!((90..=96).contains(&s.space.queue.len()));
    assert_eq!(s.tick(41), 0, "no busy loop at the byte limit");
    s.delivered();
    assert!(s.tick(42) > 0);
}

#[test]
fn twelve_kib_budget_keeps_streaming_without_retaining_the_drained_scratch_buffer() {
    let mut s = Session::new(12288);
    s.begin(0, DOWNLOAD);
    s.tick(0);
    s.delivered();
    s.tick(1);
    assert_eq!(s.delivered(), vec![(0, 1024); 8]);
    assert_eq!(s.flows.open[&0].tx.output.data.capacity(), 0);
}

#[test]
fn partially_consumed_upload_returns_capacity_before_yielding() {
    let mut s = Session::new(12_500);
    let mut offset = s.begin(0, PAUSING_UPLOAD);
    s.tick(0);
    s.delivered();
    // The upload yields with the last 1600 bytes still in the same receive run.
    for i in 1..=40 {
        let data = [7; 200];
        s.flows.receive(0, offset, &data, i == 40).unwrap();
        offset += data.len() as u64;
        s.check_budget();
    }
    assert!(s.tick(1) > 0);
    assert!(s.uploads.is_empty());
    assert_eq!(s.flows.consumed, 1 + READ_QUANTUM as u64);
    assert_eq!(s.lease.buffer_limit(), 12_500 - READ_QUANTUM);
    s.tick(2);
    assert_eq!(s.uploads, [(0, 8000)]);
    assert_eq!(s.lease.buffer_limit(), 12_500);
}

#[test]
fn exhausted_credit_does_not_prefetch_or_advance_the_cursor() {
    let mut s = Session::new(1 << 20);
    s.begin(0, DOWNLOAD);
    s.begin(4, DOWNLOAD);
    s.tick(0);
    s.delivered();
    s.peer.max_data = s.flows.tx_total;
    let cursor = s.flows.next_send;
    for ms in 1..=4 {
        assert_eq!(s.tick(ms), 0);
        assert_eq!(s.flows.next_send, cursor);
        assert_eq!(s.flows.buffered, 0);
        assert!(s.space.queue.is_empty());
    }
    s.peer.max_data += 1024;
    s.tick(5);
    assert_eq!(s.delivered(), vec![(0, 1024)]);
    s.tick(6);
    s.peer.max_data += 1024;
    s.tick(7);
    assert_eq!(s.delivered(), vec![(4, 1024)]);
}

#[test]
fn pressure_limits_each_download_batch_and_resumes_after_delivery() {
    let mut s = Session::new(4096);
    s.begin(0, DOWNLOAD);
    s.tick(0);
    s.delivered();
    for batch in 0..3 {
        s.tick(1 + 2 * batch);
        assert_eq!(s.space.buffered(), 4096);
        assert_eq!(
            s.tick(2 + 2 * batch),
            0,
            "no immediate self-wake under pressure"
        );
        assert_eq!(
            s.next_wake,
            Some(s.start + Duration::from_millis(12 + 2 * batch))
        );
        // An unrelated connection turn while the same frames are still
        // queued must not poll the reader again without available memory.
        let polls = s.transfer(0).polls;
        assert_eq!(s.tick(2 + 2 * batch), 0);
        assert_eq!(s.transfer(0).polls, polls);
        let delivered = s.delivered();
        assert_eq!(delivered.len(), 4);
        assert_eq!(
            delivered.iter().map(|(_, n)| n).sum::<usize>(),
            4096 - 4 * FRAME_OVERHEAD
        );
    }
}

#[test]
fn pure_fin_waits_for_frame_memory_then_sends_without_peer_credit() {
    let mut s = Session::new(4096);
    s.begin(0, DOWNLOAD);
    s.tick(0);
    s.delivered();
    s.tick(1);
    assert_eq!(s.space.buffered(), 4096);
    s.peer.max_data = s.flows.tx_total;
    // The EOF probe succeeds after the last batch used both budgets.
    s.transfer(0).remaining = 0;
    s.flows.open.get_mut(&0).unwrap().tx.output.finish = true;
    assert_eq!(s.tick(2), 0);
    assert_eq!(s.next_wake, Some(s.start + Duration::from_millis(12)));
    assert!(!s.flows.open[&0].tx.fin_queued);
    let polls = s.transfer(0).polls;
    assert_eq!(s.tick(2), 0);
    assert_eq!(s.transfer(0).polls, polls);
    assert_eq!(s.delivered().len(), 4);
    s.tick(3);
    assert_eq!(s.delivered(), [(0, 0)]);
    s.tick(4);
    assert!(!s.flows.open.contains_key(&0));
}

// A response already held by the transport, with room for exactly one
// reliable STREAM envelope in addition to the payload itself.
fn buffered_reply(bytes: usize) -> Session {
    let mut s = Session::new(4096);
    s.begin(0, DOWNLOAD);
    s.tick(0);
    s.delivered();
    s.transfer(0).remaining = 0;
    let tx = &mut s.flows.open.get_mut(&0).unwrap().tx;
    tx.output.data = vec![7; bytes].into();
    tx.output.finish = true;
    s.flows.buffered += tx.output.data.capacity();
    assert!(s.transfer(0).budget.retain(4096 - bytes - FRAME_OVERHEAD));
    s.check_budget();
    s
}

#[test]
fn split_data_prefix_bills_the_unsent_tail_and_each_stream_envelope() {
    let mut s = buffered_reply(3);
    s.peer.max_data = s.flows.tx_total + 1;
    s.tick(1);
    assert_eq!(s.flows.open[&0].tx.output.data.len(), 2);
    s.peer.max_data += 1;
    assert_eq!(s.tick(2), 0);
    assert_eq!(s.next_wake, Some(s.start + Duration::from_millis(12)));
    assert_eq!(s.flows.open[&0].tx.output.data.len(), 2);
    assert_eq!(s.delivered(), [(0, 1)]);
    s.tick(3);
    assert_eq!(s.delivered(), [(0, 1)]);
    s.peer.max_data += 1;
    s.tick(4);
    assert!(s.flows.open[&0].tx.fin_queued);
    assert_eq!(s.delivered(), [(0, 1)]);
}

#[test]
fn partially_queued_batch_waits_for_memory_instead_of_self_waking() {
    let mut s = buffered_reply(2 * FRAME_BYTES);
    assert_eq!(s.tick(1), 0);
    assert_eq!(s.next_wake, Some(s.start + Duration::from_millis(11)));
    assert_eq!(s.space.queue.len(), 1);
    assert_eq!(s.flows.open[&0].tx.output.data.len(), FRAME_BYTES);
    // Memory can return through another reservation without a local ACK.
    assert!(s.transfer(0).budget.retain(0));
    s.tick(11);
    assert_eq!(s.delivered(), [(0, FRAME_BYTES), (0, FRAME_BYTES)]);
}

#[test]
fn acknowledged_local_fin_preserves_incoming_bytes_until_peer_fin() {
    let mut s = Session::new(12_500);
    let offset = s.begin(0, UPLOAD);
    s.tick(0);
    s.delivered();
    // End only the sending direction. The application still wants input.
    s.flows.open.get_mut(&0).unwrap().tx.output.finish = true;
    s.transfer(0).wake.as_ref().unwrap().wake_by_ref();
    s.tick(1);
    assert_eq!(s.delivered(), vec![(0, 0)]);
    s.tick(2);
    s.flows.receive(0, offset + 3, b"def", true).unwrap();
    s.tick(3);
    assert!(s.uploads.is_empty(), "a gap before FIN is not EOF");
    s.flows.receive(0, offset, b"abc", false).unwrap();
    s.tick(4);
    assert_eq!(s.uploads, vec![(0, 6)]);
    assert!(s.delivered().is_empty(), "no second FIN");
    assert!(!s.flows.open.contains_key(&0));
}

#[test]
fn deferred_open_keeps_original_input_and_counts_only_one_request() {
    let mut s = Session::new(12_500);
    s.service.config.max_bidi_total = 1;
    s.lease.busy.set(true);
    s.begin(0, UPLOAD);
    s.begin(0, UPLOAD);
    s.flows.receive(0, 4, b"def", true).unwrap();
    assert!(s.tick(0) > 0);
    assert!(s.flows.open[&0].buffered() >= 4);
    assert_eq!(s.flows.bidi_count, 0);
    assert!(!s.flows.draining);
    assert_eq!(s.lease.attempts.get(), 1);
    s.flows.receive(0, 1, b"abc", false).unwrap();
    assert!(s.tick(1) > 0);
    s.lease.busy.set(false);
    s.tick(2);
    s.tick(3);
    assert_eq!(s.uploads, [(0, 6)]);
    assert_eq!(s.flows.session.observed, 1);
    assert_eq!(s.flows.bidi_count, 1);
    assert_eq!(s.flows.next_bidi, 4);
    assert!(s.flows.draining);
    assert!(s.flows.session.abandoned.is_empty());
    assert_eq!(s.lease.attempts.get(), 3);
}

#[test]
fn deferred_open_can_be_cancelled_or_drained_without_dispatch() {
    let mut s = Session::new(12_500);
    s.lease.busy.set(true);
    s.begin(0, UPLOAD);
    s.begin(4, UPLOAD);
    s.flows.receive(4, 1, b"payload", true).unwrap();
    s.tick(0);
    assert!(s.flows.session.abandoned.is_empty());
    s.flows.cancel(&mut s.space, 0, Some(5)).unwrap();
    s.flows.drain();
    s.lease.busy.set(false);
    s.tick(1);
    assert_eq!(s.flows.session.abandoned, [0, 4]);
    assert_eq!(s.lease.attempts.get(), 2);
    assert_eq!(s.flows.next_bidi, 0);
    s.delivered(); // Acknowledge the control preface before checking drain.
    assert!(s.flows.drained());
    assert_eq!(s.flows.consumed, 13);
    assert!(s.uploads.is_empty());
}

#[test]
fn deferred_open_batches_credit_if_the_pool_fills_before_retry() {
    let mut s = Session::new(12_500);
    s.lease.busy.set(true);
    for id in [0, 4] {
        s.begin(id, DOWNLOAD);
    }
    s.tick(0);
    s.delivered();
    s.lease.busy.set(false);
    let mut other = s.lease.child();
    assert!(other.retain(other.buffer_limit()));
    // The pool is now genuinely full. Leave room for the reset frames
    // in the transport reservation without releasing any shared credit.
    let extra = 256;
    assert!(other.retain(other.held - extra));
    assert!(s.lease.retain(s.lease.held + extra));
    s.tick(1);
    assert_eq!(s.flows.session.abandoned, [0, 4]);
    assert_eq!(s.lease.attempts.get(), 4);
    assert_eq!(s.flows.max_bidi, 100);
    assert_eq!(s.flows.pending_bidi.as_ref().unwrap().limit, 102);
    drop(other);
    s.tick(2);
    assert_eq!(s.flows.max_bidi, 102);
    assert_eq!(s.flows.bidi_count, 0);
}

#[test]
fn deferred_open_exhaustion_rejects_once_and_waits_for_final_size() {
    let mut s = Session::new(12_500);
    s.lease.busy.set(true);
    s.begin(0, UPLOAD);
    for ms in 0..4 {
        assert!(s.tick(ms) > 0);
        assert!(s.flows.session.abandoned.is_empty());
    }
    s.tick(4);
    assert_eq!(s.lease.attempts.get(), 5);
    assert_eq!(s.flows.session.abandoned, [0]);
    assert!(matches!(s.flows.open[&0].role, Role::Discard));
    assert_eq!(s.flows.open[&0].buffered(), 0);
    s.flows.receive(0, 1, b"more", true).unwrap();
    s.tick(5);
    s.tick(6); // Expire the normal MAX_STREAMS batching delay.
    assert_eq!(s.flows.max_bidi, 101);
    assert_eq!(s.flows.consumed, 5);
    assert_eq!(s.flows.session.abandoned, [0]);
    assert!(s.uploads.is_empty());
}

#[test]
fn rejected_stream_keeps_flow_credit_but_does_not_block_existing_or_later_streams() {
    let mut s = Session::new(12_500);
    let offset = s.begin(0, UPLOAD);
    s.tick(0);
    s.delivered();
    let mut other = s.lease.child();
    assert!(other.retain(other.buffer_limit()));
    for _ in 0..2 {
        s.flows
            .open(4, &s.peer, &s.lease, &s.service, s.start, &mut s.space)
            .unwrap();
    }
    assert!(matches!(s.flows.open[&4].role, Role::Discard));
    assert_eq!(
        s.space.queue.len(),
        2,
        "one RESET_STREAM and one STOP_SENDING"
    );
    assert_eq!(s.space.queue[0].data, [4, 4, TestApp::REJECTED as u8, 0]);
    assert_eq!(s.space.queue[1].data, [5, 4, TestApp::REJECTED as u8]);
    drop(other);
    let total = s.flows.rx_total;
    s.flows.receive(4, 10, b"abc", false).unwrap();
    assert_eq!(s.flows.rx_total, total + 13);
    assert_eq!(s.flows.open[&4].buffered(), 0);
    s.flows.cancel(&mut s.space, 4, Some(20)).unwrap();
    assert_eq!(s.flows.rx_total, total + 20);
    assert_eq!(s.flows.max_bidi, 101);
    s.flows.receive(0, offset, b"one", true).unwrap();
    let offset = s.begin(8, UPLOAD);
    s.flows.receive(8, offset, b"more", true).unwrap();
    s.tick(1);
    s.uploads.sort_unstable();
    assert_eq!(s.uploads, [(0, 3), (8, 4)]);
}

impl Session {
    fn transfer(&mut self, id: u64) -> &mut Transfer {
        let Role::Bidi(stream) = &mut self.flows.open.get_mut(&id).unwrap().role else {
            panic!("expected a request stream");
        };
        stream
    }
}

#[test]
fn only_ready_streams_poll_and_deadlines_survive_sibling_turns() {
    let mut s = Session::new(1 << 20);
    for id in (0..400).step_by(4) {
        s.begin(id, UPLOAD);
    }
    let at = s.start + Duration::from_millis(99);
    s.transfer(4).deadline = Some(at);
    s.tick(0);
    let wake = s.transfer(8).wake.clone().unwrap();
    wake.wake_by_ref();
    wake.wake_by_ref();
    s.flows.receive(12, 1, b"abc", false).unwrap();
    s.tick(1);
    assert_eq!(s.next_wake, Some(at));
    for id in (0..400).step_by(4) {
        assert_eq!(
            s.transfer(id).polls,
            if id == 8 || id == 12 { 2 } else { 1 }
        );
    }
    s.flows.cancel(&mut s.space, 8, Some(1)).unwrap();
    wake.wake_by_ref();
    s.tick(99);
    assert_eq!(s.transfer(4).polls, 2);
    assert_eq!(s.transfer(12).polls, 2);
    assert_eq!(s.transfer(0).polls, 1);
}

#[test]
fn an_exhausted_send_grant_still_wakes_the_source_once_to_check_for_eof() {
    let mut s = Session::new(1 << 20);
    s.peer.max_data = 2; // one control byte plus one response byte
    s.begin(0, DOWNLOAD);
    assert_ne!(s.tick(0), 0);
    assert_eq!(s.tick(1), 0);
    assert_eq!(s.transfer(0).polls, 2);
    s.tick(2);
    assert_eq!(s.transfer(0).polls, 2);
    let wake = s.transfer(0).wake.clone().unwrap();
    wake.wake();
    s.tick(3);
    assert_eq!(s.transfer(0).polls, 3, "EOF wake at zero credit");
    s.peer.max_data += 4;
    s.tick(4);
    assert_eq!(s.transfer(0).polls, 4);
}

#[test]
fn blocked_reader_is_polled_again_only_on_its_own_notification() {
    let mut s = Session::new(1 << 20);
    s.begin(0, DOWNLOAD);
    s.tick(0);
    s.delivered();
    s.transfer(0).waiting = true;
    s.tick(1);
    let wake = s.transfer(0).wake.clone().unwrap();
    s.begin(4, DOWNLOAD);
    for i in 2..6 {
        s.tick(i);
        s.delivered();
    }
    assert_eq!(s.transfer(0).polls, 2);
    s.transfer(0).waiting = false;
    wake.wake_by_ref();
    s.tick(6);
    assert_eq!(s.transfer(0).polls, 3);
}

#[test]
fn readers_woken_together_share_the_window_on_the_first_resumed_turn() {
    let mut s = Session::new(1 << 20);
    s.window = 4096;
    for id in [0, 4] {
        s.begin(id, DOWNLOAD);
    }
    s.tick(0);
    s.delivered();
    for id in [0, 4] {
        s.transfer(id).waiting = true;
    }
    s.tick(1);
    assert!(s.delivered().is_empty());
    for id in [0, 4] {
        let reader = s.transfer(id);
        reader.waiting = false;
        reader.wake.as_ref().unwrap().wake_by_ref();
    }
    s.tick(2);
    assert_eq!(s.delivered(), [(0, 1024), (0, 1024), (4, 1024), (4, 1024)]);
}

#[test]
fn duplicate_fin_does_not_poll_a_waiting_reader_again() {
    let mut s = Session::new(1 << 20);
    s.begin(0, DOWNLOAD);
    s.tick(0);
    s.delivered();
    s.transfer(0).waiting = true;
    s.tick(1);
    s.flows.receive(0, 0, &[DOWNLOAD], true).unwrap();
    s.tick(2);
    assert_eq!(s.transfer(0).polls, 2);
}

#[test]
fn a_single_stream_window_update_and_a_blocked_sibling_deadline_are_independent() {
    let mut s = Session::new(1 << 20);
    s.peer.bidi_data = 1;
    for id in [0, 4, 8] {
        s.begin(id, DOWNLOAD);
    }
    let expires = s.start + Duration::from_millis(5);
    s.transfer(0).deadline = Some(expires);
    s.tick(0);
    s.delivered();
    s.tick(1); // last-byte EOF check
    s.flows.credit(4, 33).unwrap();
    s.tick(2);
    assert_eq!(s.delivered(), [(4, 32)]);
    assert_eq!(s.next_wake, Some(expires));
    assert_eq!(s.transfer(0).polls, 2);
    assert_eq!(s.transfer(8).polls, 2);
    s.tick(5);
    assert_eq!(s.transfer(0).polls, 3);
    assert_eq!(s.transfer(8).polls, 2);
    let removed = s.transfer(0).wake.clone().unwrap();
    s.flows.cancel(&mut s.space, 0, None).unwrap();
    s.wakes.0.store(0, Ordering::Relaxed);
    removed.wake();
    assert_eq!(s.wakes.0.load(Ordering::Relaxed), 0);
    s.tick(6);
    assert!(s.next_wake.unwrap() > expires);
}

#[test]
fn additional_control_streams_obey_credit_stop_and_drain() {
    let mut s = Session::new(1 << 20);
    for id in [7, 11] {
        let flow = s.flows.open.get_mut(&id).unwrap();
        flow.tx.limit = 1;
        flow.tx.output.data.extend(b"abc");
        s.flows.buffered += flow.buffered();
    }
    s.peer.uni_streams = 2;
    s.tick(0);
    assert_eq!(s.delivered(), [(3, 1), (7, 1)]);
    s.flows.drain();
    assert!(!s.flows.drained());
    s.peer.uni_streams = 3;
    s.flows.credit(11, 3).unwrap();
    s.flows.credit(7, 3).unwrap();
    assert_eq!(s.flows.credit(15, 1), Err(5));
    s.tick(1);
    assert!(!s.flows.drained());
    assert_eq!(s.delivered(), [(7, 2), (11, 3)]);
    assert!(s.flows.drained());
    for id in [7, 11] {
        assert_eq!(
            s.flows.cancel(&mut s.space, id, None),
            Err(Close::Application(CONTROL_STOPPED))
        );
    }
}

#[test]
fn side_stream_writes_cannot_spend_the_request_output_reservation() {
    let mut s = Session::new(256);
    s.tick(0);
    s.delivered();
    s.begin(0, WAIT_FOR_CONTROL);
    s.tick(1);
    assert_eq!(s.flows.open[&7].tx.offset, 0);
    assert_eq!(s.flows.buffered, 239);
}

#[test]
fn blocked_reader_defers_its_receive_window_until_woken() {
    let mut s = Session::new(1 << 20);
    s.begin(0, WAIT_FOR_CONTROL);
    s.flows
        .receive(0, 1, &vec![b'!'; WINDOW as usize / 2], false)
        .unwrap();
    s.tick(0);
    assert_eq!(s.flows.open[&0].limit, WINDOW);
    s.transfer(0).waiting = false;
    s.transfer(0).wake.as_ref().unwrap().wake_by_ref();
    s.tick(1);
    assert!(s.flows.open[&0].limit > WINDOW);
}

#[test]
fn feedback_batches_without_delaying_dependent_instructions() {
    let mut s = Session::new(1 << 20);
    for id in [0, 4, 8] {
        s.begin(id, FEEDBACK);
        s.flows.receive(id, 1, &[], true).unwrap();
    }
    s.begin(12, WAIT_FOR_CONTROL);
    s.tick(0);
    assert_eq!(
        s.delivered(),
        [(3, 1), (0, 1), (4, 1), (8, 1), (7, 7), (12, 232), (11, 3)]
    );
}

#[test]
fn stop_at_fin_keeps_the_response_alive_on_a_late_reset() {
    let mut s = Session::new(1 << 20);
    s.begin(0, FEEDBACK);
    s.flows.receive(0, 1, &[], true).unwrap();
    s.tick(0);
    s.flows.cancel(&mut s.space, 0, Some(1)).unwrap();
    assert!(s.flows.open[&0].stopped);
    assert!(s.delivered().contains(&(0, 1)));
}

#[test]
fn buffered_fin_is_a_separate_reliable_frame_with_two_slots_and_full_credit() {
    for (window, stream, connection, budget, immediate) in [
        (2048, 5, 5, 4096, true),
        (1024, 5, 5, 4096, false),
        (2048, 4, 5, 4096, false),
        (2048, 5, 4, 4096, false),
        (2048, 5, 5, 2 * FRAME_OVERHEAD + 4, false),
    ] {
        let mut s = Session::new(4096);
        s.tick(0);
        s.delivered();
        s.window = window;
        s.peer.bidi_data = stream;
        s.peer.max_data = s.flows.tx_total + connection;
        let offset = s.begin(0, BRIEF);
        s.flows.receive(0, offset, &[], true).unwrap();
        s.transfer(0).remaining = 4096 - budget;
        let wakes = s.tick(1);
        assert_eq!(s.transfer(0).polls, 1);
        assert_eq!(s.flows.open[&0].tx.fin_queued, immediate);
        assert_eq!(s.space.queue[0].data[0], 0x0e);
        if immediate {
            assert_eq!(wakes, 0);
            assert_eq!(s.space.queue[1].data, [0x0f, 0, 1, 4, 7, 7, 7, 7]);
            assert!(!s.flows.open[&0].complete());
            // ACKing FIN first must not retire the prefix on a draining stream.
            s.flows.drain();
            let prefix = s.space.queue.pop_front().unwrap();
            let fin = s.space.queue.pop_front().unwrap();
            s.flows.acknowledge(0, fin.data.len());
            assert!(!s.flows.drained());
            assert!(!s.flows.open[&0].complete());
            s.flows.acknowledge(0, prefix.data.len());
            assert!(s.flows.open[&0].complete());
            s.tick(2);
            assert!(!s.flows.open.contains_key(&0));
            assert!(s.flows.drained());
        } else {
            assert!(wakes > 0);
            assert_eq!(s.delivered(), [(0, 1)]);
            assert!(s.transfer(0).budget.retain(0));
            s.flows.credit(0, 5).unwrap();
            s.peer.max_data += 4;
            s.tick(2);
            assert_eq!(s.delivered(), [(0, 4)]);
        }
    }
}

#[test]
fn delayed_uploads_keep_writer_wakes_and_finish_during_drain() {
    let mut s = Session::new(65536);
    s.tick(0);
    s.delivered();
    for (id, bytes) in [
        (0, FRAME_BYTES),
        (4, FRAME_BYTES),
        (8, FRAME_BYTES - 1),
        (12, FRAME_BYTES),
    ] {
        let offset = s.begin(id, BRIEF);
        s.flows.receive(id, offset, &vec![0; bytes], true).unwrap();
    }

    // The one-frame request can finish in this turn.
    // Large uploads retain their source and writer notification.
    let wakes = s.tick(1);
    assert!(!s.flows.completed_upload(8)); // Exactly 1024 received bytes.
    assert!(!s.flows.completed_upload(0)); // 1025 bytes, response FIN still pending.
    assert_eq!(s.delivered(), [(0, 1), (4, 1), (8, 1), (8, 4), (12, 1)]);
    assert!(wakes > 0);
    for id in [0, 4, 12] {
        assert_eq!(s.transfer(id).remaining, 4);
        assert_eq!(s.transfer(id).polls, 1);
    }
    s.flows.drain();
    s.tick(4);
    assert_eq!(s.delivered(), [(0, 4), (4, 4), (12, 4)]);
    assert!(!s.flows.drained());
    s.tick(5);
    assert!(s.flows.drained());
}

#[cfg(target_os = "linux")]
#[test]
fn isolated_upload_returns_credit_after_the_last_ack_without_a_timer() {
    let mut s = Session::new(65536);
    s.service.app.initial_write = false;
    s.tick(0);
    s.delivered();
    let offset = s.begin(0, BRIEF);
    s.flows.receive(0, offset, &[0; FRAME_BYTES], true).unwrap();
    // One complete request, no dispatch delay and no other ready streams.
    assert!(s.tick(0) > 0);
    assert_eq!(s.delivered(), [(0, 1)]);
    assert_eq!(s.flows.max_bidi, 100);
    s.tick(0);
    assert_eq!(s.delivered(), [(0, 4)]);
    assert_eq!(s.flows.max_bidi, 100);
    s.tick(0);
    assert_eq!(s.flows.max_bidi, 101);
    assert!(s.flows.pending_bidi.is_none());
    assert_eq!(s.space.queue.len(), 1);
    let mut frame = &s.space.queue[0].data[..];
    assert_eq!(varint(&mut frame), Some(0x12));
    assert_eq!(varint(&mut frame), Some(101));
    assert!(frame.is_empty());
    s.delivered();
    s.tick(4);
    assert!(s.space.queue.is_empty());
}

#[cfg(target_os = "linux")]
#[test]
fn final_upload_ack_obeys_session_drain_and_pending_credit() {
    for draining in [false, true] {
        let mut s = Session::new(65536);
        s.service.app.initial_write = false;
        s.tick(0);
        s.delivered();
        if !draining {
            // An earlier short reply has already earned, but not advertised, a slot.
            let first = s.begin(0, BRIEF);
            s.flows.receive(0, first, &[], true).unwrap();
            s.tick(0);
            s.delivered();
            s.tick(0);
            assert_eq!(s.flows.pending_bidi.as_ref().unwrap().limit, 101);
        }
        let offset = s.begin(4, BRIEF);
        s.flows.receive(4, offset, &[0; FRAME_BYTES], true).unwrap();
        s.tick(0);
        s.delivered();
        s.tick(0);
        s.delivered();
        // Model a session that consumed GOAWAY in the control pass.
        s.flows.session.shutting_down = draining;
        s.tick(0);
        if draining {
            assert!(s.flows.draining);
            assert_eq!(s.flows.max_bidi, 100);
            assert!(s.flows.pending_bidi.is_none());
            assert!(
                s.space
                    .queue
                    .iter()
                    .all(|frame| frame.data.first() != Some(&0x12))
            );
        } else {
            assert_eq!(s.flows.max_bidi, 100);
            assert_eq!(s.flows.pending_bidi.as_ref().unwrap().limit, 102);
            assert!(s.space.queue.is_empty());
        }
    }
}

#[cfg(target_os = "linux")]
#[test]
fn multiplexed_short_requests_keep_independent_delivery_on_one_packet() {
    let mut s = Session::new(65536);
    s.service.app.initial_write = false;
    s.tick(0);
    s.delivered();
    for id in [0, 4, 8] {
        let offset = s.begin(id, BRIEF);
        s.flows.receive(id, offset, &[], true).unwrap();
    }
    assert_eq!(s.tick(0), 0);
    assert_eq!(s.space.queue.len(), 3);
    for (frame, id) in s.space.queue.iter().zip([0, 4]) {
        assert_eq!(frame.single(), Some(id));
        assert_eq!(frame.data, [15, id as u8, 0, 5, b'K', 7, 7, 7, 7]);
        assert_eq!(s.flows.open[&id].tx.outstanding, frame.data.len());
    }
    let before = s.space.buffered();
    s.space
        .pack_replies_with(17, &Default::default(), true, None, |_| false);
    assert_eq!(s.space.queue.len(), 3);
    s.space
        .pack_replies_with(18, &Default::default(), true, None, |_| false);
    assert_eq!(s.space.queue.len(), 2);
    assert!(s.space.buffered() <= before);
    s.check_budget();
    s.space.cancel(0);
    assert_eq!(s.delivered(), [(4, 5), (8, 5)]);
    assert!(s.flows.open[&4].complete());
    assert!(!s.flows.open[&0].complete());
}

#[test]
fn timely_upload_burst_keeps_all_short_replies_in_one_turn() {
    let mut s = Session::new(65536);
    s.service.app.initial_write = false;
    s.tick(0);
    s.delivered();
    for id in [0, 4] {
        let offset = s.begin(id, BRIEF);
        s.flows
            .receive(id, offset, &[0; FRAME_BYTES], true)
            .unwrap();
    }
    assert!(!s.flows.completed_upload(0)); // Receive FIN queued but not consumed.
    assert_eq!(s.tick(0), 0);
    assert_eq!(s.flows.completed_upload(0), cfg!(target_os = "linux"));
    assert_eq!(s.delivered(), [(0, 1), (0, 4), (4, 1), (4, 4)]);
    s.tick(0);
    assert_eq!(s.flows.max_bidi, 100);
    assert_eq!(s.flows.pending_bidi.as_ref().unwrap().limit, 102);
    assert_eq!(s.next_wake, Some(s.start + STREAM_CREDIT_DELAY));
    s.tick(1);
    assert_eq!(s.flows.max_bidi, 102);
    assert_eq!(s.space.queue.len(), 1);
}

#[cfg(target_os = "linux")]
#[test]
fn upload_pacing_distinguishes_an_idle_poll_from_backlogged_dispatch() {
    let mut pacing = UploadPacing::default();
    let t = Instant::now();
    assert!(!pacing.on_turn(t));
    // A quiet connection can have requests 8 ms apart on an idle worker.
    pacing.begin_batch(false);
    assert!(!pacing.on_turn(t + Duration::from_millis(8)));
    // A turn left work queued. The same gap now indicates a delay.
    pacing.begin_batch(true);
    assert!(pacing.on_turn(t + Duration::from_millis(16)));
    // An empty poll must neither clear nor extend an existing window.
    pacing.begin_batch(false);
    assert!(pacing.on_turn(t + Duration::from_millis(24)));
    pacing.begin_batch(false);
    assert!(!pacing.on_turn(t + Duration::from_millis(32)));
    assert!(pacing.on_turn(t + Duration::from_millis(34)));
}

#[test]
fn upload_pacing_expires_without_a_timer_and_ignores_idle_periods() {
    let mut pacing = UploadPacing::default();
    let start = Instant::now();
    let turn = |us| start + Duration::from_micros(us);
    assert!(!pacing.on_turn(turn(0)));
    assert!(!pacing.on_turn(turn(999)));
    assert!(pacing.on_turn(turn(1_999)));
    for i in 1..32 {
        assert!(pacing.on_turn(turn(1_999 + 500 * i)));
    }
    assert!(!pacing.on_turn(turn(17_999)));
    assert!(!pacing.on_turn(turn(33_999)));
    assert!(pacing.on_turn(turn(34_999)));
    assert!(!pacing.on_turn(turn(100_000)));
}
