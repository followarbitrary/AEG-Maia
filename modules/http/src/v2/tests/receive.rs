use super::regression::PausedUpload;
use super::*;

const STREAM: usize = 128 * 1024;
const CONNECTION: usize = 512 * 1024;

fn frames(mut wire: &[u8]) -> impl Iterator<Item = Frame<'_>> {
    std::iter::from_fn(move || {
        let frame = parse(wire).unwrap()?;
        wire = &wire[9 + frame.payload.len()..];
        Some(frame)
    })
}

fn advertised(client: &Client) -> (usize, usize) {
    let mut stream = INITIAL_WINDOW as usize;
    let mut connection = stream;
    for frame in frames(&client.peer.wire) {
        match frame.kind {
            SETTINGS if frame.flags == 0 => {
                for entry in frame.payload.chunks_exact(6) {
                    if entry[..2] == [0, 4] {
                        stream = number(&entry[2..]) as usize;
                    }
                }
            }
            WINDOW_UPDATE if frame.id == 0 => connection += number(frame.payload) as usize,
            _ => {}
        }
    }
    (stream, connection)
}

#[test]
fn partial_frames_survive_read_boundaries_compaction_and_would_block() {
    let mut input = Input::default();
    let mut peer = Peer::default();
    peer.input.resize(CHUNK - 7, 0);
    let payload: Vec<_> = (0..MAX_FRAME).map(|i| i as u8).collect();
    push(&mut peer.input, DATA, END_STREAM, 1, &payload);
    push(&mut peer.input, PING, 0, 0, b"12345678");
    assert_eq!(input.read(&mut peer, CHUNK).unwrap(), CHUNK);
    input.consume(CHUNK - 7);
    let tail = std::mem::take(&mut peer.input);
    assert_eq!(
        input.read(&mut peer, CHUNK).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    assert_eq!(input.len(), 7);
    assert!(parse(&input).unwrap().is_none());
    peer.input = tail;
    while parse(&input).unwrap().is_none() {
        assert!(input.read(&mut peer, CHUNK).unwrap() > 0);
    }
    assert_eq!(parse(&input).unwrap().unwrap().payload, payload);
    assert_eq!(input.capacity(), MAX_FRAME + 9);
    input.consume(MAX_FRAME + 9);
    assert!(input.is_empty());
    assert_eq!(input.read(&mut peer, CHUNK).unwrap(), 17);
    input.trim_excess(CHUNK);
    assert_eq!(input.capacity(), CHUNK);
    assert_eq!(parse(&input).unwrap().unwrap().payload, b"12345678");
}

#[test]
fn discarding_a_padded_frame_returns_both_windows_immediately() {
    let mut client = Client::new();
    let handler = crate::RouteConfig::default().build_handler().unwrap();
    headers(&mut client.peer.input, 1, false, POST);
    assert!(client.tick_with(0, handler.as_ref()));
    client.peer.wire.clear();
    let mut payload = vec![0; MAX_FRAME];
    payload[0] = 100;
    push(&mut client.peer.input, DATA, 8, 1, &payload);
    assert!(client.tick_with(1, handler.as_ref()));
    assert_eq!(client.session.streams.get_mut(1).unwrap().queued(), 0);
    let mut granted = [0; 2];
    for f in frames(&client.peer.wire).filter(|f| f.kind == WINDOW_UPDATE) {
        granted[f.id as usize] += number(f.payload) as usize;
    }
    assert_eq!(granted, [MAX_FRAME; 2]);
}

#[test]
fn waiting_for_a_buffered_handler_releases_the_upload_and_unused_fields() {
    struct Buffered;
    impl Handler for Buffered {
        fn respond(&self, ctx: &HttpContext) -> crate::Reply {
            assert_eq!(ctx.body, [1; 4096]);
            assert_eq!(ctx.header("x").unwrap().len(), 100);
            crate::Reply::Pending(Box::new(PausedUpload))
        }
    }
    let mut client = Client::new();
    let mut block = POST.to_vec();
    block.extend_from_slice(b"\x00\x01x\x64");
    block.extend_from_slice(&[b'a'; 100]);
    headers(&mut client.peer.input, 1, false, &block);
    push(&mut client.peer.input, DATA, 0, 1, &[1; 4096]);
    assert!(client.tick_with(0, &Buffered));
    let uploading = client.session.lease.buffer_limit();
    push(&mut client.peer.input, DATA, END_STREAM, 1, &[]);
    assert!(client.tick_with(1, &Buffered));
    assert!(client.logs.is_empty());
    assert!(client.session.streams.get_mut(1).unwrap().is_exchange());
    assert!(client.session.lease.buffer_limit() >= uploading + 4096 + 100);
}

#[test]
fn initial_upload_windows_follow_the_available_buffer_budget() {
    let minimum = minimum_buffer_bytes(&HttpConfig::default());
    for (budget, expected) in [
        (minimum, (65_535, 65_535)),
        (minimum + 2 * STREAM, (65_536, STREAM)),
        (HttpConfig::default().max_buffer_bytes, (STREAM, CONNECTION)),
    ] {
        let mut client = Client::with_budget(budget);
        assert!(client.tick(0));
        assert_eq!(advertised(&client), expected);
    }

    // Sibling reservations can also disable the enlarged windows.
    let mut client = Client::new();
    let mut sibling = client.session.lease.for_stream().unwrap();
    assert!(sibling.retain(client.cfg.max_buffer_bytes - minimum));
    client.session = Session::new(client.session.lease);
    client.session.start(&client.cfg, &App, client.start);
    assert!(client.tick(0));
    assert_eq!(advertised(&client), (65_535, 65_535));
}

fn fill(client: &mut Client, id: u32, bytes: usize) {
    assert_eq!(bytes % MAX_FRAME, 0);
    for _ in 0..bytes / MAX_FRAME {
        push(&mut client.peer.input, DATA, 0, id, &[0; MAX_FRAME]);
        assert!(client.tick(1));
    }
}

#[test]
fn a_paused_upload_can_use_the_new_window_before_settings_ack() {
    let mut client = Client::new();
    client.peer.input.truncate(client.peer.input.len() - 9);
    headers(&mut client.peer.input, 1, false, POST);
    assert!(client.tick_with(0, &PausedUpload));
    fill(&mut client, 1, 65_536);
    assert_eq!(client.session.streams.get_mut(1).unwrap().queued(), 65_536);
    push(&mut client.peer.input, SETTINGS, ACK, 0, &[]);
    assert!(client.tick(2));
    assert!(!client.session.closing);
}

#[test]
fn the_initial_connection_grant_must_be_fully_written() {
    let mut client = Client::new();
    let settings = parse(&client.session.output).unwrap().unwrap();
    client.peer.write_limit = Some(9 + settings.payload.len() + 12);
    headers(&mut client.peer.input, 1, false, POST);
    assert!(client.tick_with(0, &PausedUpload));
    fill(&mut client, 1, 65_536);
    assert!(client.session.closing);
    let end = frames(&client.session.output).last().unwrap();
    assert_eq!(
        (end.kind, number(&end.payload[4..])),
        (GOAWAY, FLOW_CONTROL_ERROR)
    );
}

#[test]
fn exhausting_one_stream_pauses_only_its_rate_until_the_update_is_flushed() {
    let mut client = Client::new();
    client.cfg.max_body_bytes = CONNECTION;
    client.cfg.min_read_bytes_per_sec = 1024 * 1024;
    for id in [1, 3] {
        headers(&mut client.peer.input, id, false, POST);
    }
    assert!(client.tick(0));
    client.peer.write_limit = Some(0);
    fill(&mut client, 1, STREAM);
    assert!(client.tick(1100));
    assert!(client.session.streams.get_mut(1).is_some());
    assert!(client.session.streams.get_mut(3).is_none());
    assert_eq!(client.logs[0].status, 408);

    client.peer.write_limit = None;
    client.peer.flush_blocked = true;
    assert!(client.tick(1400));
    assert!(client.tick(2500));
    assert_eq!(client.logs.len(), 1);
    client.peer.flush_blocked = false;
    assert!(client.tick(2600));
    // One millisecond of grace was already spent receiving the first window.
    assert!(client.tick(3598));
    assert_eq!(client.logs.len(), 1);
    assert!(client.tick(3599));
    assert_eq!(client.logs[1].status, 408);
}

#[test]
fn cancelling_an_upload_during_drain_reopens_a_full_connection_window() {
    let mut client = Client::new();
    client.cfg.max_body_bytes = CONNECTION;
    for id in [1, 3, 5, 7] {
        headers(&mut client.peer.input, id, false, POST);
    }
    // The first four uploads stall and the fifth is a buffered request.
    client.cfg.keep_alive_max_requests = 5;
    assert!(client.tick_with(0, &PausedUpload));
    headers(&mut client.peer.input, 9, false, POST);
    assert!(client.tick(0));
    assert!(client.session.drain_until.is_some());
    client.peer.wire.clear();
    for id in [1, 3, 5, 7] {
        fill(&mut client, id, STREAM);
    }
    assert!(client.session.streams.rates_paused());
    // An empty END_STREAM still fits with both windows exhausted.
    push(&mut client.peer.input, DATA, END_STREAM, 1, &[]);
    assert!(client.tick(2));
    assert!(client.session.streams.get_mut(1).unwrap().ended);
    assert!(client.peer.wire.is_empty());
    reset(&mut client.peer.input, 3, CANCEL);
    assert!(client.tick(2));
    let refund = frames(&client.peer.wire).next().unwrap();
    assert_eq!(
        (refund.kind, refund.id, number(refund.payload) as usize),
        (WINDOW_UPDATE, 0, STREAM)
    );
    assert!(!client.session.streams.rates_paused());
    push(&mut client.peer.input, DATA, END_STREAM, 9, b"ok");
    assert!(client.tick(3));
    assert!(client.tick(4));
    assert_eq!(client.logs[0].status, 200);
}

#[test]
fn upstream_wait_and_closed_stream_window_exclude_their_overlap_once() {
    use std::sync::atomic::{AtomicBool, Ordering};

    #[derive(Clone, Default)]
    struct Gate(Arc<AtomicBool>);

    impl Handler for Gate {
        fn begin_body(&self, _: &HttpContext) -> Result<crate::BodyMode, u16> {
            Ok(crate::BodyMode::Exchange(Box::new(self.clone())))
        }
    }

    impl crate::Exchange for Gate {
        fn chunk(&mut self, _: &[u8]) -> Result<(), u16> {
            Ok(())
        }

        fn buffered_bytes(&self) -> usize {
            0
        }

        fn poll(
            &mut self,
            _: &ExchangeContext,
            _: &Waker,
            _: bool,
        ) -> Result<crate::ExchangePoll, u16> {
            if self.0.load(Ordering::Relaxed) {
                Ok(crate::ExchangePoll::Receive)
            } else {
                Ok(crate::ExchangePoll::Wait(None))
            }
        }
    }

    let mut client = Client::new();
    client.cfg.max_body_bytes = CONNECTION;
    client.cfg.min_read_bytes_per_sec = 1024 * 1024;
    headers(&mut client.peer.input, 1, false, POST);
    let gate = Gate::default();
    assert!(client.tick_with(0, &gate));
    fill(&mut client, 1, STREAM);
    // The application resumes before its first WINDOW_UPDATE can be written.
    gate.0.store(true, Ordering::Relaxed);
    client.session.streams.schedule(1);
    client.peer.write_limit = Some(0);
    assert!(client.tick(1000));
    client.peer.write_limit = None;
    assert!(client.tick(1700));
    assert!(client.tick(2699));
    assert!(client.logs.is_empty());
    assert!(client.tick(2700));
    assert_eq!(client.logs[0].status, 408);
}

#[test]
fn a_full_upload_does_not_stall_a_sibling_and_stream_overflow_refunds_once() {
    let mut client = Client::new();
    client.cfg.max_body_bytes = CONNECTION;
    headers(&mut client.peer.input, 1, false, POST);
    assert!(client.tick_with(0, &PausedUpload));
    client.peer.wire.clear();
    fill(&mut client, 1, STREAM);
    assert!(client.peer.wire.is_empty());
    headers(&mut client.peer.input, 3, false, POST);
    push(&mut client.peer.input, DATA, END_STREAM, 3, b"ok");
    assert!(client.tick(2));
    assert!(client.tick(3));
    assert_eq!(client.logs[0].status, 200);
    assert_eq!(client.session.streams.get_mut(1).unwrap().queued(), STREAM);
    client.peer.wire.clear();
    // A padded DATA frame counts against both windows, including the pad length.
    push(&mut client.peer.input, DATA, 8, 1, &[0]);
    assert!(client.tick(4));
    let mut replies = frames(&client.peer.wire);
    let error = replies.next().unwrap();
    assert_eq!(
        (error.kind, error.id, number(error.payload)),
        (RST_STREAM, 1, FLOW_CONTROL_ERROR)
    );
    let update = replies.next().unwrap();
    assert_eq!(
        (update.kind, update.id, number(update.payload) as usize),
        (WINDOW_UPDATE, 0, STREAM + 1)
    );
    assert!(replies.next().is_none());
    assert!(client.session.streams.is_empty());
}

#[test]
fn only_a_complete_stream_update_allows_more_data_while_the_writer_is_blocked() {
    for written in [12, 13] {
        let mut client = Client::new();
        client.cfg.max_body_bytes = CONNECTION;
        headers(&mut client.peer.input, 1, false, POST);
        assert!(client.tick(0));
        client.peer.wire.clear();
        client.peer.write_limit = Some(written);
        fill(&mut client, 1, STREAM);
        assert_eq!(client.peer.wire.len(), written);
        push(&mut client.peer.input, DATA, 0, 1, b"x");
        assert!(client.tick(2));
        assert_eq!(client.session.streams.get_mut(1).is_some(), written == 13);
        reset(&mut client.peer.input, 1, CANCEL);
        assert!(client.tick(3));
        client.peer.write_limit = None;
        assert!(client.tick(4));
        let total: usize = frames(&client.peer.wire)
            .filter(|f| f.kind == WINDOW_UPDATE && f.id == 0)
            .map(|f| number(f.payload) as usize)
            .sum();
        assert_eq!(total, STREAM + 1);
        assert!(client.session.streams.is_empty());
    }
}

#[test]
fn negotiation_short_prefetch_does_not_limit_later_read_batches() {
    let mut input = Input {
        storage: PREFACE.to_vec(),
        start: 0,
        end: PREFACE.len(),
    };
    input.consume(PREFACE.len());
    let mut peer = Peer::default();
    for _ in 0..FRAME_BUDGET {
        push(&mut peer.input, PING, 0, 0, b"12345678");
    }
    let mut reads = 0;
    let mut frames = 0;
    while !peer.input.is_empty() {
        assert!(input.read(&mut peer, CHUNK).unwrap() > 0);
        reads += 1;
        while let Some(frame) = parse(&input).unwrap() {
            assert_eq!(frame.payload, b"12345678");
            input.consume(9 + frame.payload.len());
            frames += 1;
        }
    }
    assert_eq!(frames, FRAME_BUDGET);
    assert!(reads <= 2, "{reads} reads for one small batch");
}

#[test]
fn negotiation_consumed_input_can_be_released_under_pressure() {
    let mut client = Client::with_budget(minimum_buffer_bytes(&HttpConfig::default()));
    let mut sibling = client.session.lease.for_stream().unwrap();
    assert!(sibling.retain(client.cfg.max_buffer_bytes - connection_reserve()));
    let input = std::mem::take(&mut client.peer.input);
    client.io.prefetched = input.len();
    client.io.input.end = input.len();
    client.io.input.storage = input;
    assert!(
        client.tick(0),
        "consumed input must not close an idle connection"
    );
    assert_eq!(client.io.input.capacity(), 0);
    drop(sibling);
    headers(&mut client.peer.input, 1, true, POST);
    assert!(client.tick(1));
    assert_eq!(client.logs[0].status, 200);
}
