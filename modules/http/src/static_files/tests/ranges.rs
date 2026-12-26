use super::*;

fn with_fields(method: &str, fields: &[(&str, &str)]) -> HttpContext {
    let mut ctx = request(method, "/file");
    ctx.request
        .headers
        .extend(fields.iter().map(|&(name, value)| Header {
            name: name.into(),
            value: value.into(),
        }));
    ctx
}

fn field<'a>(response: &'a StreamResponse, name: &str) -> Option<&'a str> {
    let mut fields = response
        .headers
        .iter()
        .filter(|h| h.name.eq_ignore_ascii_case(name));
    let value = fields.next()?.value.as_str();
    assert!(fields.next().is_none(), "duplicate {name}");
    Some(value)
}

#[test]
fn single_ranges_bound_reads_and_ignore_invalid_or_multiple_ranges() {
    let dir = Fixture::new();
    let path = dir.root().join("file");
    fs::write(&path, b"0123456789").unwrap();
    let handler = StaticFileHandler::open(&dir.root()).unwrap();
    let worker = Worker::new();
    for (range, status, content_range, expected) in [
        ("bytes=0-0", 206, Some("bytes 0-0/10"), "0"),
        ("BYTES=0002-5", 206, Some("bytes 2-5/10"), "2345"),
        ("bytes=7-", 206, Some("bytes 7-9/10"), "789"),
        ("bytes=-3", 206, Some("bytes 7-9/10"), "789"),
        ("bytes=-20", 206, Some("bytes 0-9/10"), "0123456789"),
        (
            "bytes=8-18446744073709551616",
            206,
            Some("bytes 8-9/10"),
            "89",
        ),
        ("bytes=18446744073709551616-", 416, Some("bytes */10"), ""),
        ("bytes=-0", 416, Some("bytes */10"), ""),
        ("bytes=10-", 416, Some("bytes */10"), ""),
        ("bytes=4-3", 200, None, "0123456789"),
        ("bytes=+2-3", 200, None, "0123456789"),
        ("bytes=2-3,5-6", 200, None, "0123456789"),
        ("bytes=-", 200, None, "0123456789"),
        ("items=1-2", 200, None, "0123456789"),
    ] {
        let ctx = with_fields("GET", &[("rAnGe", range)]);
        let (mut response, charge) = worker.serve(&handler, &ctx);
        assert_eq!(response.status, status, "{range}");
        assert_eq!(field(&response, "Content-Range"), content_range, "{range}");
        assert_eq!(response.length, Some(expected.len() as u64));
        assert_eq!(charge, expected.len());
        assert_eq!(worker.body(&mut response), expected.as_bytes());
    }
    let (head, charge) = worker.serve(&handler, &with_fields("HEAD", &[("Range", "bytes=1-2")]));
    assert_eq!((head.status, head.length, charge), (200, Some(10), 0));
    assert_eq!(field(&head, "Content-Range"), None);
    fs::write(path, b"").unwrap();
    let (empty, charge) = worker.serve(&handler, &with_fields("GET", &[("Range", "bytes=0-")]));
    assert_eq!((empty.status, charge), (416, 0));
    assert_eq!(field(&empty, "Content-Range"), Some("bytes */0"));
}

#[test]
fn validators_follow_the_open_file_and_precede_ranges() {
    let dir = Fixture::new();
    let path = dir.root().join("file");
    let write = |path: &std::path::Path, bytes: &[u8]| {
        fs::write(path, bytes).unwrap();
        fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(std::time::UNIX_EPOCH + Duration::new(784111777, 123400000))
            .unwrap();
    };
    write(&path, b"old");
    let handler = StaticFileHandler::open(&dir.root())
        .unwrap()
        .with_headers(vec![Header {
            name: "Cache-Control".into(),
            value: "public".into(),
        }]);
    let worker = Worker::new();
    let (head, _) = worker.serve(&handler, &request("HEAD", "/file"));
    assert_eq!(field(&head, "Accept-Ranges"), Some("bytes"));
    let tag = field(&head, "ETag").unwrap();
    assert!(tag.starts_with('"') && tag.ends_with('"'));
    let date = "Sun, 06 Nov 1994 08:49:37 GMT";
    let old = "Sun, 06 Nov 1994 08:49:36 GMT";
    assert_eq!(field(&head, "Last-Modified"), Some(date));
    let weak = format!("W/{tag}");
    let list = format!(r#""other,tag", {weak}"#);
    let range = ("Range", "bytes=1-");
    for (fields, expected) in [
        (vec![("If-None-Match", "*"), range], 304),
        (vec![("If-None-Match", &list), range], 304),
        (
            vec![("If-None-Match", "\"other\""), ("if-none-match", tag)],
            304,
        ),
        (vec![("If-Modified-Since", date)], 304),
        (vec![("If-Modified-Since", old)], 200),
        (vec![("If-Modified-Since", "invalid")], 200),
        (
            vec![("If-Modified-Since", old), ("If-Modified-Since", date)],
            200,
        ),
        (
            vec![
                ("If-None-Match", "\"old\""),
                ("If-Modified-Since", date),
                range,
            ],
            206,
        ),
        (vec![("If-Match", &weak), ("If-None-Match", "*")], 412),
        (
            vec![("If-Match", tag), ("If-Unmodified-Since", old), range],
            206,
        ),
        (vec![("If-Unmodified-Since", old), range], 412),
        (vec![("If-Range", &weak), range], 200),
        (vec![("If-Range", tag), range], 206),
        (vec![("If-Range", old), range], 200),
        (vec![("If-Range", "invalid"), range], 200),
        (vec![("If-Range", tag), ("If-Range", tag), range], 200),
        (vec![range, range], 200),
    ] {
        let (mut response, charge) = worker.serve(&handler, &with_fields("GET", &fields));
        assert_eq!(response.status, expected, "{fields:?}");
        assert_eq!(field(&response, "ETag"), Some(tag));
        assert_eq!(field(&response, "Last-Modified"), Some(date));
        if expected != 412 {
            assert_eq!(field(&response, "Cache-Control"), Some("public"));
        }
        let body = match expected {
            206 => "ld",
            200 => "old",
            _ => "",
        };
        assert_eq!(charge, body.len());
        assert_eq!(worker.body(&mut response), body.as_bytes());
    }
    let new = dir.root().join("replacement");
    write(&new, b"new");
    fs::rename(new, &path).unwrap();
    let (mut changed, _) = worker.serve(&handler, &with_fields("GET", &[("If-Range", tag), range]));
    assert_eq!(changed.status, 200);
    assert_ne!(field(&changed, "ETag"), Some(tag));
    assert_eq!(worker.body(&mut changed), b"new");
    // The replacement has exactly the same HTTP date as the original.
    // It must not be possible to resume the old body with the new suffix.
    let (mut changed, _) =
        worker.serve(&handler, &with_fields("GET", &[("If-Range", date), range]));
    assert_eq!(changed.status, 200);
    assert_eq!(worker.body(&mut changed), b"new");
    fs::remove_file(path).unwrap();
    let (missing, _) = worker.serve(&handler, &with_fields("GET", &[("If-None-Match", "*")]));
    assert_eq!(missing.status, 404);
}

#[test]
fn failed_preconditions_and_ranges_do_not_publish_cacheable_empty_files() {
    let dir = Fixture::new();
    fs::write(dir.root().join("file"), b"abc").unwrap();
    let handler = StaticFileHandler::open(&dir.root())
        .unwrap()
        .with_headers(vec![
            Header {
                name: "Cache-Control".into(),
                value: "public, max-age=600".into(),
            },
            Header {
                name: "Content-Encoding".into(),
                value: "gzip".into(),
            },
        ]);
    let worker = Worker::new();
    for (name, value, status) in [("Range", "bytes=10-", 416), ("If-Match", "\"old\"", 412)] {
        let (response, charge) = worker.serve(&handler, &with_fields("GET", &[(name, value)]));
        assert_eq!((response.status, charge), (status, 0));
        assert_eq!(field(&response, "Cache-Control"), Some("no-store"));
        assert_eq!(field(&response, "Content-Encoding"), None);
    }
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn native_range_fallback_reads_only_the_selected_bytes() {
    let dir = Fixture::new();
    let data: Vec<_> = (0..100_000).map(|i| (i % 251) as u8).collect();
    fs::write(dir.root().join("file"), &data).unwrap();
    let handler = StaticFileHandler::open(&dir.root()).unwrap();
    let worker = Worker::new();
    let ctx = with_fields("GET", &[("Range", "bytes=9999-89998")]);
    let Reply::Pending(mut open) = handler.respond(&ctx) else {
        panic!()
    };
    let mut transfer = None;
    let mut poll = || {
        open.poll_plain_http1(
            &worker.ctx,
            &worker.signal,
            &mut None,
            &mut transfer,
            &mut None,
        )
        .unwrap()
    };
    assert!(matches!(poll(), ExchangePoll::Wait(None)));
    worker.wait();
    let ExchangePoll::Ready { mut response, .. } = poll() else {
        panic!()
    };
    let transfer = transfer.unwrap();
    assert_eq!(transfer.remaining(), 80_000);
    response.reader = transfer.fallback(4096);
    assert_eq!(worker.body(&mut response), data[9999..=89998]);
}
