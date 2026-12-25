//! Hold the real process-shared lock across a tick, independently of scheduling.
use super::*;
use aeg_maia::memory::SharedMemory;
use std::hash::RandomState;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Wake;

const REGION: &str = "http::admission";
const INSERT: &[u8] = b"\x83\x86\x84\x01\x01a\x40\x01x\x01y";
const INDEXED: &[u8] = b"\x83\x86\x84\x01\x01a\xbe";

#[derive(Default)]
struct Wakes(AtomicUsize);
impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

fn setup() -> (Client, Arc<SharedMemory>, Admission) {
    let mut client = Client::new();
    let cfg = &mut client.cfg;
    cfg.max_connections = 2;
    cfg.max_concurrent_streams = 2;
    cfg.max_streams_per_sec = 2;
    cfg.max_hpack_bytes_per_sec = (INSERT.len() + INDEXED.len()) as u32;
    let bytes = 4 * 128;
    let mut spec = crate::admission::region(cfg, bytes).unwrap();
    spec.name = REGION.into();
    let memory = Arc::new(SharedMemory::create_with_regions(4096 + bytes, &[spec]).unwrap());
    let admission = Admission::shared(
        memory.clone(),
        cfg,
        crate::admission::capacity(bytes),
        RandomState::new(),
        0,
        1,
    )
    .unwrap();
    client.session.lease = admission
        .acquire("127.0.0.1:1".parse().unwrap(), cfg)
        .unwrap();
    assert!(client.tick(0));
    client.peer.wire.clear();
    (client, memory, admission)
}

#[test]
fn busy_new_stream_resumes_in_order_without_more_input_or_double_charging() {
    for fragmented in [false, true] {
        let (mut c, memory, admission) = setup();
        if fragmented {
            push(&mut c.peer.input, HEADERS, END_STREAM, 1, &INSERT[..3]);
            assert!(c.tick(1));
            push(
                &mut c.peer.input,
                CONTINUATION,
                END_HEADERS,
                1,
                &INSERT[3..],
            );
        } else {
            headers(&mut c.peer.input, 1, true, INSERT);
        }
        headers(&mut c.peer.input, 3, true, INDEXED);
        let pending = c.peer.input.clone();
        let guard = memory.try_region(REGION).unwrap().unwrap();
        let wakes = Arc::new(Wakes::default());
        assert!(c.tick_watched(2, &App, &Waker::from(wakes.clone())));
        assert!(
            c.peer.wire.is_empty(),
            "a busy lock must not reset the stream"
        );
        assert_eq!(c.session.last, 0);
        assert!(c.session.hpack.decoder.decode(b"\xbe", 1024).is_err());
        assert!(c.logs.is_empty() && c.peer.input.is_empty());
        assert_eq!(&*c.io.input, pending);
        assert_eq!(
            c.io.reading,
            Some(c.start + Duration::from_millis(if fragmented { 1 } else { 2 }))
        );
        assert_eq!(wakes.0.load(Ordering::Relaxed), 1);
        drop(guard);
        let counts = admission.flush(Arc::default()).unwrap().unwrap();
        assert_eq!((counts.h2_deferred, counts.busy, counts.buffer), (1, 0, 0));
        assert!(c.tick(3));
        assert_eq!(c.session.last, 3);
        assert_eq!(c.logs.len(), 2);
        assert!(c.logs.iter().all(|l| l.status == 200));
        assert!(c.session.hpack.decoder.decode(b"\xbf", 1024).is_err());
        assert!(c.io.input.is_empty() && c.io.reading.is_none());
    }
}

#[test]
fn same_tick_continuation_compacts_into_existing_credit_when_busy() {
    let (mut c, memory, admission) = setup();
    push(&mut c.peer.input, HEADERS, END_STREAM, 1, &INSERT[..3]);
    push(
        &mut c.peer.input,
        CONTINUATION,
        END_HEADERS,
        1,
        &INSERT[3..],
    );
    let guard = memory.try_region(REGION).unwrap().unwrap();
    assert!(c.tick(1));
    assert!(c.peer.wire.is_empty());
    assert!(c.io.input.capacity() + c.session.block_capacity() <= CHUNK);
    drop(guard);
    admission.flush(Arc::default()).unwrap();
    assert!(c.tick(2));
    assert_eq!(c.logs.len(), 1);
    assert_eq!(c.logs[0].status, 200);
}

#[test]
fn an_uncharged_receive_buffer_cannot_be_parked_across_turns() {
    let (mut c, memory, _) = setup();
    c.io.input = Input::default();
    assert!(c.session.lease.retain(connection_reserve()));
    headers(&mut c.peer.input, 1, true, INSERT);
    let _guard = memory.try_region(REGION).unwrap().unwrap();
    assert!(c.tick(1));
    assert_refused(&c);
    assert_eq!(c.io.input.capacity(), 0);
}

#[test]
fn drain_does_not_dispatch_a_parked_request() {
    let (mut c, memory, _) = setup();
    headers(&mut c.peer.input, 1, true, POST);
    let guard = memory.try_region(REGION).unwrap().unwrap();
    assert!(c.tick(1));
    drop(guard);
    let mut turn = Turn {
        now: c.start + Duration::from_millis(2),
        rate_now: c.start,
        write_blocked: false,
        coalesce: false,
        config: &c.cfg,
        handler: &App,
        worker: &c.worker,
        tls: &None,
        fields: AccessFields::ALL,
        logs: &mut c.logs,
        waker: Waker::noop(),
    };
    assert!(!c.io.drive(&mut c.peer, &mut c.session, &mut turn, true));
    assert!(c.logs.is_empty());
    let frame = parse(&c.peer.wire).unwrap().unwrap();
    assert_eq!((frame.kind, number(frame.payload)), (GOAWAY, 0));
}

fn assert_refused(c: &Client) {
    let frame = parse(&c.peer.wire).unwrap().unwrap();
    assert_eq!(
        (frame.kind, frame.id, number(frame.payload)),
        (RST_STREAM, 1, REFUSED_STREAM)
    );
    assert_eq!(c.peer.wire.len(), 13);
    assert!(c.logs.is_empty() && c.io.input.is_empty());
}

#[test]
fn persistent_contention_is_bounded_and_preserves_hpack_on_refusal() {
    let (mut c, memory, admission) = setup();
    headers(&mut c.peer.input, 1, true, INSERT);
    let guard = memory.try_region(REGION).unwrap().unwrap();
    for ms in 1..=5 {
        admission.flush(Arc::default()).unwrap();
        assert!(c.tick(ms));
        if ms < 5 {
            assert!(c.peer.wire.is_empty());
        }
    }
    assert_refused(&c);
    let counts = admission
        .flush(Arc::default())
        .unwrap()
        .expect("deferrals must not suppress the first actual refusal");
    assert_eq!((counts.busy, counts.buffer), (1, 0));
    drop(guard);
    headers(&mut c.peer.input, 3, true, INDEXED);
    assert!(c.tick(6));
    assert_eq!(c.logs[0].status, 200);
}

#[test]
fn exhausted_stream_table_refuses_immediately_and_preserves_hpack() {
    let (mut c, _, _) = setup();
    let a = c.session.lease.for_stream().unwrap();
    let b = c.session.lease.for_stream().unwrap();
    headers(&mut c.peer.input, 1, true, INSERT);
    assert!(c.tick(1));
    assert_refused(&c);
    drop((a, b));
    headers(&mut c.peer.input, 3, true, INDEXED);
    assert!(c.tick(2));
    assert_eq!(c.logs[0].status, 200);
}
