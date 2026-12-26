use super::*;

fn router(dir: &Fixture, options: &str) -> crate::Router {
    let mut route: crate::RouteConfig = toml::from_str(options).unwrap();
    route.static_root = Some(dir.root());
    route.path = "/docs/".into();
    crate::Router::new(&crate::HttpConfig {
        routes: vec![route],
        ..Default::default()
    })
    .unwrap()
}

fn get(encoding: &str, fields: &[(&str, &str)]) -> HttpContext {
    let mut ctx = request("GET", "/docs/");
    for (name, value) in
        std::iter::once(("Accept-Encoding", encoding)).chain(fields.iter().copied())
    {
        ctx.request.headers.push(Header {
            name: name.into(),
            value: value.into(),
        });
    }
    ctx
}

fn fixture() -> Fixture {
    let dir = Fixture::new();
    let docs = dir.root().join("docs");
    fs::create_dir(&docs).unwrap();
    fs::write(docs.join("index.html"), b"original").unwrap();
    // Distinct sentinel bytes prove these are served verbatim.
    fs::write(docs.join("index.html.br"), b"br!").unwrap();
    fs::write(docs.join("index.html.gz"), b"gzip!").unwrap();
    dir
}

#[test]
fn sidecars_keep_original_mime_and_have_independent_cache_entries() {
    let dir = fixture();
    let router = router(&dir, "compression = { precompressed = true }\ncache = {}");
    let worker = Worker::new();
    let mut tags = std::collections::BTreeSet::new();
    for (accept, coding, expected) in [
        ("identity", None, "original"),
        ("br, gzip", Some("br"), "br!"),
        ("br;q=0.1, gzip", Some("gzip"), "gzip!"),
    ] {
        let ctx = get(accept, &[]);
        let (mut first, _) = worker.serve(&router, &ctx);
        assert_eq!(first.status, 200);
        assert_eq!(
            field(&first, "Content-Type"),
            Some("text/html; charset=utf-8")
        );
        assert_eq!(field(&first, "Content-Encoding"), coding);
        assert_eq!(field(&first, "Vary"), Some("Accept-Encoding"));
        assert!(tags.insert(field(&first, "ETag").unwrap().to_owned()));
        assert_eq!(first.length, Some(expected.len() as u64));
        assert_eq!(worker.body(&mut first), expected.as_bytes());
        let Reply::Stream(mut hit) = router.respond(&ctx) else {
            panic!("missing variant hit")
        };
        assert_eq!(field(&hit, "Content-Encoding"), coding);
        assert_eq!(worker.body(&mut hit), expected.as_bytes());
    }
}

#[test]
fn sidecar_selection_precedes_preconditions_and_byte_offsets() {
    let dir = fixture();
    let router = router(
        &dir,
        "compression = { precompressed = true, gzip = true, min_length = 1 }",
    );
    let worker = Worker::new();
    let mut head = get("gzip", &[]);
    head.request.method = "HEAD".into();
    let (head, charge) = worker.serve(&router, &head);
    assert_eq!((head.length, charge), (Some(5), 0));
    assert_eq!(field(&head, "Content-Encoding"), Some("gzip"));
    let tag = field(&head, "ETag").unwrap();
    let (fresh, _) = worker.serve(&router, &get("gzip", &[("If-None-Match", tag)]));
    assert_eq!(fresh.status, 304);
    assert_eq!(field(&fresh, "Vary"), Some("Accept-Encoding"));
    assert_eq!(field(&fresh, "Content-Encoding"), Some("gzip"));
    let (mut part, _) = worker.serve(
        &router,
        &get("gzip", &[("If-Range", tag), ("Range", "bytes=1-")]),
    );
    assert_eq!(part.status, 206);
    assert_eq!(field(&part, "Content-Range"), Some("bytes 1-4/5"));
    assert_eq!(field(&part, "Content-Encoding"), Some("gzip"));
    assert_eq!(worker.body(&mut part), b"zip!");
    let (error, _) = worker.serve(&router, &get("gzip", &[("Range", "bytes=5-")]));
    assert_eq!(error.status, 416);
    assert_eq!(field(&error, "Content-Encoding"), None);
    assert_eq!(field(&error, "Content-Range"), Some("bytes */5"));
}

#[test]
fn require_a_public_original_and_fresh_unlinked_variant() {
    let dir = fixture();
    let router = router(&dir, "compression = { precompressed = true }");
    let worker = Worker::new();
    let docs = dir.root().join("docs");
    let set_time = |leaf: &str, nanos| {
        fs::File::options()
            .write(true)
            .open(docs.join(leaf))
            .unwrap()
            .set_modified(std::time::UNIX_EPOCH + Duration::new(784111777, nanos))
            .unwrap();
    };
    set_time("index.html", 900_000_000);
    set_time("index.html.br", 100_000_000);
    let (mut fallback, _) = worker.serve(&router, &get("br, gzip", &[]));
    assert_eq!(worker.body(&mut fallback), b"gzip!");
    #[cfg(unix)]
    {
        fs::remove_file(docs.join("index.html.br")).unwrap();
        let secret = dir.0.join("secret");
        fs::write(&secret, b"outside").unwrap();
        symlink(secret, docs.join("index.html.br")).unwrap();
    }
    fs::hard_link(docs.join("index.html.gz"), docs.join("other")).unwrap();
    let (mut identity, _) = worker.serve(&router, &get("br, gzip", &[]));
    assert_eq!(worker.body(&mut identity), b"original");
    let (refused, _) = worker.serve(&router, &get("br, gzip, identity;q=0", &[]));
    assert_eq!(refused.status, 406);
    fs::remove_file(docs.join("index.html")).unwrap();
    let (missing, _) = worker.serve(&router, &get("br, identity;q=0", &[]));
    assert_eq!(missing.status, 404);
}

#[test]
fn dynamic_static_fallback_uses_weak_validators_and_keeps_identity_ranges() {
    let dir = fixture();
    let router = router(
        &dir,
        "compression = { precompressed = true, gzip = true, min_length = 1 }",
    );
    let docs = dir.root().join("docs");
    let original = b"abcdefgh".repeat(20_000);
    fs::write(docs.join("index.html"), &original).unwrap();
    fs::remove_file(docs.join("index.html.gz")).unwrap();
    let worker = Worker::new();
    let (mut response, _) = worker.serve(&router, &get("gzip", &[]));
    assert_eq!(field(&response, "Content-Encoding"), Some("gzip"));
    assert_eq!(field(&response, "Accept-Ranges"), None);
    assert_eq!(response.length, None);
    let tag = field(&response, "ETag").unwrap().to_owned();
    let strong = tag.strip_prefix("W/").unwrap();
    let encoded = worker.body(&mut response);
    assert_eq!(crate::parity::decode("gzip", &encoded), original);
    let mut head = get("gzip", &[]);
    head.request.method = "HEAD".into();
    let (head, charge) = worker.serve(&router, &head);
    assert_eq!((head.status, head.length, charge), (200, None, 0));
    assert_eq!(field(&head, "Content-Encoding"), Some("gzip"));
    assert_eq!(field(&head, "ETag"), Some(tag.as_str()));
    let (matched, _) = worker.serve(&router, &get("gzip", &[("If-None-Match", strong)]));
    assert_eq!(matched.status, 304);
    assert_eq!(field(&matched, "ETag"), Some(tag.as_str()));
    let (failed, _) = worker.serve(&router, &get("gzip", &[("If-Match", strong)]));
    assert_eq!(failed.status, 412);
    assert_eq!(field(&failed, "Content-Encoding"), None);
    let (mut range, _) = worker.serve(&router, &get("gzip", &[("Range", "bytes=2-5")]));
    assert_eq!(range.status, 206);
    assert_eq!(field(&range, "Content-Encoding"), None);
    assert_eq!(field(&range, "ETag"), Some(strong));
    assert_eq!(worker.body(&mut range), b"cdef");
}

#[cfg(any(target_os = "linux", target_os = "macos", windows))]
#[test]
fn plaintext_transfers_use_selected_files_but_never_bypass_dynamic_compression() {
    let dir = fixture();
    let router = router(
        &dir,
        "compression = { precompressed = true, brotli = true, min_length = 1 }",
    );
    let worker = Worker::new();
    let docs = dir.root().join("docs");
    let sidecar = docs.join("index.html.br");
    let source = b"html-body".repeat(8192);
    let encoded_file = vec![0x73; 65_536];
    fs::write(docs.join("index.html"), &source).unwrap();
    fs::write(&sidecar, &encoded_file).unwrap();
    for stored in [true, false] {
        if !stored {
            fs::remove_file(&sidecar).unwrap();
        }
        let Reply::Pending(mut open) = router.respond(&get("br", &[])) else {
            panic!()
        };
        let mut transfer = None;
        let mut body = None;
        let mut poll = || {
            open.poll_plain_http1(
                &worker.ctx,
                &worker.signal,
                &mut None,
                &mut transfer,
                &mut body,
            )
            .unwrap()
        };
        assert!(matches!(poll(), ExchangePoll::Wait(None)));
        worker.wait();
        let ExchangePoll::Ready { mut response, .. } = poll() else {
            panic!()
        };
        assert!(body.is_none());
        assert_eq!(field(&response, "Content-Encoding"), Some("br"));
        assert_eq!(transfer.is_some(), stored);
        if let Some(file) = transfer {
            assert_eq!(file.remaining(), encoded_file.len() as u64);
            response.reader = file.into_cache_reader(&worker.ctx).0;
            assert_eq!(worker.body(&mut response), encoded_file);
        } else {
            assert_eq!(
                crate::parity::decode("br", &worker.body(&mut response)),
                source
            );
        }
    }
}
