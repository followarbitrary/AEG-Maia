use super::sendfile::{after_head, setup};
use super::*;
use crate::admission::Admission;
use std::fs;

#[test]
fn exhausted_block_starts_refill_on_the_last_budgeted_write() {
    struct Signal(std::sync::mpsc::Sender<()>);
    impl std::task::Wake for Signal {
        fn wake(self: Arc<Self>) {
            let _ = self.0.send(());
        }
    }

    let (_dir, data, handler, mut state) = setup(65_536 + 17);
    let (tx, rx) = std::sync::mpsc::channel();
    state.waker = Some(Arc::new(Signal(tx)).into());
    let cfg = HttpConfig::default();
    let mut client = ScriptedIo::new(&request("/large"));
    let drive = |state: &mut State, client: &mut ScriptedIo| {
        if state.waiting {
            rx.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        let before = client.output.len();
        assert!(tick(state, client, &cfg, &handler, false, Instant::now()).alive);
        assert!(client.output.len() - before <= IO_BUDGET);
    };
    drive(&mut state, &mut client); // Submit lookup.
    drive(&mut state, &mut client); // Send head and submit first read.
    drive(&mut state, &mut client);
    assert_eq!(after_head(&client.output, data.len()), &data[..IO_BUDGET]);
    assert!(state.yielded && !state.waiting);
    drive(&mut state, &mut client);
    assert_eq!(after_head(&client.output, data.len()), &data[..65_536]);
    assert!(state.waiting && !state.yielded);
    assert!(state.write_progress.waiting());
    drive(&mut state, &mut client); // The file thread wakes us for the tail.
    assert_eq!(after_head(&client.output, data.len()), data);
    assert!(state.file.is_none() && !state.waiting);
}

#[test]
fn file_pool_block_is_charged_once_and_survives_short_writes_and_rename() {
    for (size, block) in [(31, 31), (16_417, 8192), (131_089, 65_536)] {
        let (fixture, data, handler, mut state) = setup(size);
        // Keep small leases byte-exact while allowing the 64 KiB pool tier.
        let cfg = HttpConfig {
            max_buffer_bytes: 1024 * 1024,
            ..Default::default()
        };
        let admission = Admission::new(cfg.max_buffer_bytes);
        state.lease = admission.acquire("192.0.2.1:1234".parse().unwrap(), &cfg);
        let mut client = ScriptedIo::new(&[request("/large"), request("/tail")].concat());
        client.write_allowance = 3;
        let deadline = Instant::now() + Duration::from_secs(5);
        let drive = |state: &mut State, client: &mut ScriptedIo| {
            assert!(Instant::now() < deadline);
            let before = client.output.len();
            assert!(tick(state, client, &cfg, &handler, false, Instant::now()).alive);
            assert!(client.output.len() - before <= IO_BUDGET);
            assert_eq!(
                state.retained_bytes() + admission.buffer_hint().free_bytes(),
                cfg.max_buffer_bytes
            );
            std::thread::yield_now();
        };
        while state.file.is_none() {
            drive(&mut state, &mut client);
        }
        assert_eq!(client.output, b"HTT");
        let header = state.output.len();
        assert_eq!(state.output.capacity(), header);
        assert_eq!(
            state.retained_bytes(),
            state.input.capacity() + header + block
        );
        // Subsequent reads must still come from the descriptor we validated.
        fs::rename(fixture.0.join("large"), fixture.0.join("moved")).unwrap();
        fs::write(fixture.0.join("large"), b"replacement").unwrap();
        client.write_allowance = header - 3 + 17;
        while client.output.len() != header + 17 {
            drive(&mut state, &mut client);
        }
        assert!(!state.waiting, "backpressure must watch the socket");
        assert_eq!(state.requests_handled, 1);
        assert_eq!(state.file.as_ref().unwrap().remaining(), size as u64 - 17);
        assert_eq!(
            state.retained_bytes(),
            state.input.capacity() + header + block
        );
        client.write_interrupts = 1;
        client.write_allowance = usize::MAX;
        while !client.output.ends_with(b"done") {
            drive(&mut state, &mut client);
        }
        assert!(state.file.is_none());
        assert_eq!(state.retained_bytes(), state.input.capacity());
        let body = after_head(&client.output, size);
        assert_eq!(&body[..size], data);
        assert_eq!(after_head(&body[size..], 4), b"done");
    }
}

#[test]
fn blocked_file_cancels_at_the_write_deadline_without_parsing_a_pipeline() {
    let (_fixture, _, handler, mut state) = setup(65_536);
    let cfg = HttpConfig::default();
    let mut client = ScriptedIo::new(&[request("/large"), request("/tail")].concat());
    client.write_allowance = 512;
    let deadline = Instant::now() + Duration::from_secs(5);
    while client.write_allowance != 0 {
        assert!(Instant::now() < deadline);
        assert!(
            tick(
                &mut state,
                &mut client,
                &cfg,
                &handler,
                false,
                Instant::now()
            )
            .alive
        );
        std::thread::yield_now();
    }
    assert!(state.file.is_some() && !state.waiting);
    let now = state.deadline(&cfg).unwrap();
    assert!(!tick(&mut state, &mut client, &cfg, &handler, false, now).alive);
    assert!(state.file.is_none());
    assert_eq!(state.requests_handled, 1);
    assert_eq!(client.output.len(), 512);
}
