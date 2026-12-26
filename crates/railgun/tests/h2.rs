//! HTTP/2 downstream: behaviour through the `h2` client, attacks as raw
//! frames.

mod common;

use std::future::{Future, poll_fn};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use common::*;
use h2::client::SendRequest;
use http::{HeaderMap, Request, StatusCode};
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, StreamOwned};

fn h2_config() -> Arc<ClientConfig> {
    client_config(cert(), &[&rustls::version::TLS13], b"h2")
}

fn run<T>(f: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let local = tokio::task::LocalSet::new();
            tokio::time::timeout(Duration::from_secs(30), local.run_until(f))
                .await
                .expect("test timed out")
        })
}

async fn connect(addr: SocketAddr, window: u32) -> SendRequest<Bytes> {
    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    let tls = tokio_rustls::TlsConnector::from(h2_config())
        .connect(ServerName::try_from("app.test").unwrap(), tcp)
        .await
        .unwrap();
    assert_eq!(tls.get_ref().1.alpn_protocol(), Some(&b"h2"[..]));
    let (send, conn) = h2::client::Builder::new()
        .initial_window_size(window)
        .initial_connection_window_size(window)
        .handshake(tls)
        .await
        .unwrap();
    tokio::task::spawn_local(async move {
        let _ = conn.await;
    });
    send
}

struct Reply {
    status: StatusCode,
    headers: HeaderMap,
    body: Result<Vec<u8>, h2::Error>,
}

async fn fetch(
    client: &SendRequest<Bytes>,
    req: Request<()>,
    body: Option<Vec<u8>>,
) -> Result<Reply, h2::Error> {
    let mut client = client.clone().ready().await?;
    let (resp, mut tx) = client.send_request(req, body.is_none())?;
    if let Some(body) = body {
        let mut body = Bytes::from(body);
        while !body.is_empty() {
            tx.reserve_capacity(body.len());
            match poll_fn(|cx| tx.poll_capacity(cx)).await {
                Some(Ok(n)) => tx.send_data(body.split_to(n), false)?,
                _ => break,
            }
        }
        let _ = tx.send_data(Bytes::new(), true);
    }
    let (head, mut rx) = resp.await?.into_parts();
    let mut got = Vec::new();
    let body = loop {
        match rx.data().await {
            Some(Ok(d)) => {
                got.extend_from_slice(&d);
                rx.flow_control().release_capacity(d.len()).unwrap();
            }
            Some(Err(e)) => break Err(e),
            None => break Ok(got),
        }
    };
    Ok(Reply {
        status: head.status,
        headers: head.headers,
        body,
    })
}

fn get(path: &str) -> Request<()> {
    Request::get(format!("https://app.test{path}"))
        .body(())
        .unwrap()
}

/// Answers `/<n>` with `n` bytes that depend on `n`.
fn sized_origin() -> Origin {
    start_origin(|r| ok_response(&pattern(&r.target)))
}

fn pattern(target: &[u8]) -> Vec<u8> {
    let n: usize = std::str::from_utf8(&target[1..]).unwrap().parse().unwrap();
    (0..n).map(|i| (i * 7 + n) as u8).collect()
}

#[test]
fn many_streams_over_one_connection() {
    let o = sized_origin();
    let p = start_proxy(&tls_config(o.addr, cert()), 1);
    run(async {
        let c = connect(p.tls_addr, 65_535).await;
        // One first, so the client knows the stream limit before the rush.
        fetch(&c, get("/1"), None).await.unwrap();
        let all = (0..300usize).map(|i| {
            let c = c.clone();
            async move {
                let path = format!("/{}", i * 97);
                let r = fetch(&c, get(&path), None).await.unwrap();
                assert_eq!(r.status, 200);
                assert_eq!(r.headers["content-length"], (i * 97).to_string());
                assert!(r.body.unwrap() == pattern(path.as_bytes()), "body {i}");
            }
        });
        futures_util::future::join_all(all).await;
    });
    assert_eq!(o.requests().len(), 301);
    assert!(o.accepted() <= 128, "{} upstream connections", o.accepted());
}

#[test]
fn request_head_is_translated() {
    let o = start_origin(|_| ok_response(b""));
    let p = start_proxy(&tls_config(o.addr, cert()), 1);
    run(async {
        let c = connect(p.tls_addr, 65_535).await;
        let req = Request::get("https://app.test:8443/a/b?c=d")
            .header("cookie", "a=1")
            .header("cookie", "b=2")
            .header("te", "trailers")
            .header("x-one", "1")
            .body(())
            .unwrap();
        assert_eq!(fetch(&c, req, None).await.unwrap().status, 200);
    });
    let head = o.requests()[0].head_str();
    assert!(head.starts_with("GET /a/b?c=d HTTP/1.1\r\nHost: app.test:8443\r\n"));
    assert!(head.contains("\r\ncookie: a=1; b=2\r\n"), "{head}");
    assert!(head.contains("\r\nx-one: 1\r\n"), "{head}");
    assert!(!head.contains("te: "), "{head}");
    assert!(!head.to_lowercase().contains("transfer-encoding"), "{head}");
}

#[test]
fn response_head_is_translated() {
    let o = start_origin(|_| {
        b"HTTP/1.1 201 Made\r\nX-Mixed-Case: v\r\nSet-Cookie: a\r\nSet-Cookie: b\r\n\
          Connection: keep-alive, X-Hop\r\nX-Hop: secret\r\nKeep-Alive: timeout=5\r\n\
          Content-Length: 2\r\n\r\nhi"
            .to_vec()
    });
    let p = start_proxy(&tls_config(o.addr, cert()), 1);
    run(async {
        let c = connect(p.tls_addr, 65_535).await;
        let r = fetch(&c, get("/"), None).await.unwrap();
        assert_eq!(r.status, 201);
        assert_eq!(r.headers["x-mixed-case"], "v");
        assert_eq!(r.headers.get_all("set-cookie").iter().count(), 2);
        for hop in ["connection", "x-hop", "keep-alive"] {
            assert!(!r.headers.contains_key(hop), "{hop} passed on");
        }
        assert_eq!(r.body.unwrap(), b"hi");
    });
}

#[test]
fn request_bodies() {
    let o = start_origin(|r| {
        let chunked = r.head_str().contains("Transfer-Encoding: chunked");
        ok_response(&if chunked {
            dechunk(&r.body)
        } else {
            r.body.clone()
        })
    });
    let p = start_proxy(&tls_config(o.addr, cert()), 1);
    run(async {
        let c = connect(p.tls_addr, 1 << 20).await;
        for n in [0usize, 1, 16_384, 16_385, 700_000] {
            let body: Vec<u8> = (0..n).map(|i| (i * 31) as u8).collect();
            for with_length in [true, false] {
                let mut req = Request::post("https://app.test/").body(()).unwrap();
                if with_length {
                    req.headers_mut().insert("content-length", n.into());
                }
                let r = fetch(&c, req, Some(body.clone())).await.unwrap();
                assert_eq!(r.status, 200);
                assert!(r.body.unwrap() == body, "{n} {with_length}");
            }
        }
    });
}

#[test]
fn response_bodies_of_every_framing() {
    let big: Vec<u8> = (0..3_000_000u32).map(|i| (i * 13) as u8).collect();
    let b = big.clone();
    let o = start_origin(move |r| match r.target.as_slice() {
        b"/length" => ok_response(&b),
        b"/chunked" => {
            let mut out = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
            for c in b.chunks(70_001) {
                out.extend_from_slice(format!("{:x}\r\n", c.len()).as_bytes());
                out.extend_from_slice(c);
                out.extend_from_slice(b"\r\n");
            }
            out.extend_from_slice(b"0\r\nX-Trailer: t\r\n\r\n");
            out
        }
        b"/close" => {
            let mut out = b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n".to_vec();
            out.extend_from_slice(&b);
            out
        }
        b"/204" => b"HTTP/1.1 204 No Content\r\n\r\n".to_vec(),
        b"/304" => b"HTTP/1.1 304 Not Modified\r\nContent-Length: 9\r\n\r\n".to_vec(),
        _ => b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\n".to_vec(), // HEAD
    });
    let p = start_proxy(&tls_config(o.addr, cert()), 1);
    run(async {
        // A window smaller than the proxy's reads, and one that never binds.
        for window in [20_000, 16 << 20] {
            let c = connect(p.tls_addr, window).await;
            for path in ["/length", "/chunked", "/close"] {
                let r = fetch(&c, get(path), None).await.unwrap();
                assert!(r.body.unwrap() == big, "{path} {window}");
                assert_eq!(r.headers.contains_key("content-length"), path == "/length");
                assert!(!r.headers.contains_key("transfer-encoding"));
            }
            for path in ["/204", "/304"] {
                let r = fetch(&c, get(path), None).await.unwrap();
                assert_eq!(r.status.as_str(), &path[1..]);
                assert!(r.body.unwrap().is_empty());
            }
            let head = Request::head("https://app.test/head").body(()).unwrap();
            let r = fetch(&c, head, None).await.unwrap();
            assert_eq!(r.headers["content-length"], "9");
            assert!(r.body.unwrap().is_empty());
        }
    });
}

#[test]
fn cut_off_response_resets_only_its_stream() {
    let o = start_origin(|r| match r.target.as_slice() {
        b"/cut" => {
            b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\nshort".to_vec()
        }
        _ => ok_response(b"fine"),
    });
    let p = start_proxy(&tls_config(o.addr, cert()), 1);
    run(async {
        let c = connect(p.tls_addr, 65_535).await;
        // The reset may overtake the head it follows.
        let cut = fetch(&c, get("/cut"), None).await.and_then(|r| r.body);
        assert!(cut.unwrap_err().is_reset());
        let r = fetch(&c, get("/"), None).await.unwrap();
        assert_eq!(r.body.unwrap(), b"fine");
    });
}

#[test]
fn stale_pooled_connection_is_retried() {
    // Closes each connection after one response without saying so.
    let o = start_raw_origin(|mut s| {
        let mut pending = Vec::new();
        if read_request(&mut s, &mut pending).is_some() {
            s.write_all(&ok_response(b"x")).unwrap();
            // Close only once the next request is in, so the proxy's check
            // before reuse cannot see it coming.
            let _ = s.read(&mut [0u8; 1]);
        }
    });
    let p = start_proxy(&tls_config(o.addr, cert()), 1);
    run(async {
        let c = connect(p.tls_addr, 65_535).await;
        for _ in 0..4 {
            let r = fetch(&c, get("/"), None).await.unwrap();
            assert_eq!(r.status, 200);
        }
    });
}

#[test]
fn errors_are_answered_and_the_connection_survives() {
    let o = start_origin(|_| ok_response(b"ok"));
    let p = start_proxy(&tls_config(o.addr, cert()), 1);
    let dead = start_proxy(&tls_config(dead_addr(), cert()), 1);
    run(async {
        let c = connect(p.tls_addr, 65_535).await;
        let unknown = Request::get("https://other.test/").body(()).unwrap();
        assert_eq!(fetch(&c, unknown, None).await.unwrap().status, 502);
        let mismatch = Request::get("https://app.test/")
            .header("host", "other.test")
            .body(())
            .unwrap();
        assert_eq!(fetch(&c, mismatch, None).await.unwrap().status, 400);
        let mut many = get("/");
        for i in 0..80 {
            let name = http::HeaderName::try_from(format!("x-{i}")).unwrap();
            many.headers_mut().insert(name, "v".parse().unwrap());
        }
        assert_eq!(fetch(&c, many, None).await.unwrap().status, 431);
        assert_eq!(fetch(&c, get("/"), None).await.unwrap().status, 200);

        let c = connect(dead.tls_addr, 65_535).await;
        assert_eq!(fetch(&c, get("/"), None).await.unwrap().status, 502);
    });
    assert_eq!(o.requests().len(), 1);
}

#[test]
fn interim_responses_are_forwarded() {
    let o = start_origin(|_| {
        let mut r = b"HTTP/1.1 103 Early Hints\r\nLink: </a>\r\n\r\n".to_vec();
        r.extend_from_slice(&ok_response(b"done"));
        r
    });
    let p = start_proxy(&tls_config(o.addr, cert()), 1);
    run(async {
        let mut c = connect(p.tls_addr, 65_535).await.ready().await.unwrap();
        let (mut resp, _) = c.send_request(get("/"), true).unwrap();
        let hint = poll_fn(|cx| resp.poll_informational(cx))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(hint.status(), 103);
        assert_eq!(hint.headers()["link"], "</a>");
        assert_eq!(resp.await.unwrap().status(), 200);
    });
}

#[test]
fn drain_finishes_open_streams() {
    let o = start_origin(|_| {
        std::thread::sleep(Duration::from_millis(500));
        ok_response(b"late")
    });
    let p = start_proxy(&tls_config(o.addr, cert()), 1);
    let addr = p.tls_addr;
    let start = Instant::now();
    run(async {
        let idle = connect(addr, 65_535).await;
        let busy = connect(addr, 65_535).await;
        let fut = fetch(&busy, get("/"), None);
        let stop = async {
            tokio::time::sleep(Duration::from_millis(200)).await;
            tokio::task::spawn_blocking(move || drop(p)).await.unwrap();
        };
        let (r, ()) = futures_util::future::join(fut, stop).await;
        assert_eq!(r.unwrap().body.unwrap(), b"late");
        drop(idle);
    });
    assert!(
        start.elapsed() < Duration::from_secs(3),
        "drain took too long"
    );
}

// ---------------------------------------------------------------------------
// Attacks, as raw frames.

const DATA: u8 = 0;
const HEADERS: u8 = 1;
const RST_STREAM: u8 = 3;
const SETTINGS: u8 = 4;
const PING: u8 = 6;
const GOAWAY: u8 = 7;
const CONTINUATION: u8 = 9;
const END_STREAM: u8 = 1;
const END_HEADERS: u8 = 4;
const ENHANCE_YOUR_CALM: u32 = 0xb;

struct Raw(StreamOwned<ClientConnection, TcpStream>);

fn frame(kind: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let mut f = (payload.len() as u32).to_be_bytes()[1..].to_vec();
    f.extend_from_slice(&[kind, flags]);
    f.extend_from_slice(&stream.to_be_bytes());
    f.extend_from_slice(payload);
    f
}

/// HPACK: literals without indexing, no Huffman coding.
fn hpack(fields: &[(&str, &str)]) -> Vec<u8> {
    let mut b = Vec::new();
    for (k, v) in fields {
        assert!(k.len() < 127 && v.len() < 127);
        b.extend_from_slice(&[0, k.len() as u8]);
        b.extend_from_slice(k.as_bytes());
        b.push(v.len() as u8);
        b.extend_from_slice(v.as_bytes());
    }
    b
}

fn request(method: &str, path: &str, extra: &[(&str, &str)]) -> Vec<u8> {
    let mut f = vec![
        (":method", method),
        (":scheme", "https"),
        (":authority", "app.test"),
        (":path", path),
    ];
    f.extend_from_slice(extra);
    hpack(&f)
}

impl Raw {
    fn connect(addr: SocketAddr, settings: &[u8]) -> Raw {
        let tcp = TcpStream::connect(addr).unwrap();
        tcp.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        tcp.set_nodelay(true).unwrap();
        tcp.set_write_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let name = ServerName::try_from("app.test").unwrap();
        let tls = ClientConnection::new(h2_config(), name).unwrap();
        let mut c = Raw(StreamOwned::new(tls, tcp));
        let mut hello = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
        hello.extend_from_slice(&frame(SETTINGS, 0, 0, settings));
        c.0.write_all(&hello).unwrap();
        c
    }

    /// The next frame as (type, stream, payload); `None` once closed.
    fn next(&mut self) -> Option<(u8, u32, Vec<u8>)> {
        let mut h = [0u8; 9];
        self.0.read_exact(&mut h).ok()?;
        let len = u32::from_be_bytes([0, h[0], h[1], h[2]]) as usize;
        let mut payload = vec![0; len];
        self.0.read_exact(&mut payload).ok()?;
        let stream = u32::from_be_bytes([h[5], h[6], h[7], h[8]]);
        Some((h[3], stream, payload))
    }

    /// Read until the connection closes; the last GOAWAY's error code.
    fn goaway(&mut self) -> Option<u32> {
        let mut code = None;
        while let Some((kind, _, p)) = self.next() {
            if kind == GOAWAY {
                code = Some(u32::from_be_bytes(p[4..8].try_into().unwrap()));
            }
        }
        code
    }

    /// Read until stream `id` is answered or refused, or the connection ends.
    /// Hanging up earlier would cancel the request, whatever it was.
    fn answered(&mut self, id: u32) {
        while let Some((kind, stream, _)) = self.next() {
            if kind == GOAWAY || (stream == id && [HEADERS, RST_STREAM].contains(&kind)) {
                return;
            }
        }
    }

    /// Read until a frame of `kind` arrives.
    fn wait_for(&mut self, kind: u8) -> (u32, Vec<u8>) {
        loop {
            let (k, stream, p) = self.next().expect("closed early");
            if k == kind {
                return (stream, p);
            }
        }
    }
}

/// The proxy still serves others.
fn assert_alive(p: &TestProxy) {
    let addr = p.tls_addr;
    run(async move {
        let c = connect(addr, 65_535).await;
        assert_eq!(fetch(&c, get("/1"), None).await.unwrap().status, 200);
    });
}

#[test]
fn rapid_reset_is_cut_off() {
    // Paced so that every stream is accepted, and proxied, before its reset
    // arrives: the case `h2` itself does not limit.
    let slow = Arc::new(AtomicBool::new(true));
    let s = slow.clone();
    let o = start_origin(move |_| {
        if s.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_secs(1));
        }
        ok_response(b"x")
    });
    let p = start_proxy(&tls_config(o.addr, cert()), 1);
    let mut c = Raw::connect(p.tls_addr, &[]);
    let head = request("GET", "/1", &[]);
    let ping = frame(PING, 0, 0, &[0; 8]);
    let cancel = 8u32.to_be_bytes();
    let mut opened = 0u32;
    let code = 'attack: loop {
        assert!(opened < 1000, "never cut off");
        let id = 2 * opened + 1;
        opened += 1;
        let open = frame(HEADERS, END_STREAM | END_HEADERS, id, &head);
        // A PING answered means the HEADERS before it were processed.
        let _ = c.0.write_all(&[&open[..], &ping].concat());
        loop {
            match c.next() {
                Some((PING, ..)) => break,
                Some((GOAWAY, _, p)) => {
                    break 'attack u32::from_be_bytes(p[4..8].try_into().unwrap());
                }
                Some(_) => {}
                None => panic!("closed without a GOAWAY"),
            }
        }
        let _ = c.0.write_all(&frame(RST_STREAM, 0, id, &cancel));
    };
    assert_eq!(code, ENHANCE_YOUR_CALM);
    assert!((200..300).contains(&opened), "cut off after {opened}");
    slow.store(false, Ordering::SeqCst);
    assert_alive(&p);
}

#[test]
fn rapid_reset_in_one_burst_is_cut_off() {
    let o = sized_origin();
    let p = start_proxy(&tls_config(o.addr, cert()), 1);
    let mut c = Raw::connect(p.tls_addr, &[]);
    let head = request("GET", "/1", &[]);
    let mut burst = Vec::new();
    for i in 0..5000u32 {
        let id = 2 * i + 1;
        burst.extend(frame(HEADERS, END_STREAM | END_HEADERS, id, &head));
        burst.extend(frame(RST_STREAM, 0, id, &8u32.to_be_bytes()));
    }
    let _ = c.0.write_all(&burst);
    c.goaway(); // closed: this returns
    assert!(o.requests().len() < 300, "{}", o.requests().len());
    assert_alive(&p);
}

#[test]
fn continuation_flood_is_cut_off() {
    let o = sized_origin();
    let p = start_proxy(&tls_config(o.addr, cert()), 1);
    let mut c = Raw::connect(p.tls_addr, &[]);
    c.0.write_all(&frame(HEADERS, 0, 1, &request("GET", "/1", &[])))
        .unwrap();
    let more = frame(
        CONTINUATION,
        0,
        1,
        &hpack(&[("x-filler", &"a".repeat(120))]),
    );
    let mut cut = false;
    for _ in 0..100_000 {
        if c.0.write_all(&more).is_err() {
            cut = true;
            break;
        }
    }
    assert!(cut, "13 MB of headers accepted");
    assert_eq!(o.requests().len(), 0);
    assert_alive(&p);
}

#[test]
fn hpack_bomb_is_refused() {
    let o = sized_origin();
    let p = start_proxy(&tls_config(o.addr, cert()), 1);
    let mut c = Raw::connect(p.tls_addr, &[]);
    // One 3000-byte entry in the dynamic table, then 10,000 one-byte
    // references to it: 30 MB of headers in 13 KB.
    let mut block = request("GET", "/1", &[]);
    block.extend_from_slice(&[0x40, 1, b'x', 0x7f]);
    let len = 3000 - 127;
    block.extend_from_slice(&[(len % 128) as u8 | 0x80, (len / 128) as u8]);
    block.extend_from_slice(&[b'a'; 3000]);
    block.extend_from_slice(&[0x80 | 62; 10_000]);
    c.0.write_all(&frame(HEADERS, END_STREAM | END_HEADERS, 1, &block))
        .unwrap();
    c.answered(1);
    assert_eq!(o.requests().len(), 0);
    assert_alive(&p);
}

#[test]
fn zero_window_stall_is_timed_out() {
    let o = sized_origin();
    let config = tls_config(o.addr, cert()).replace("write_ms = 3000", "write_ms = 500");
    let p = start_proxy(&config, 1);
    // SETTINGS_INITIAL_WINDOW_SIZE = 0
    let mut c = Raw::connect(p.tls_addr, &[0, 4, 0, 0, 0, 0]);
    let start = Instant::now();
    let head = request("GET", "/1000", &[]);
    for id in [1, 3, 5] {
        c.0.write_all(&frame(HEADERS, END_STREAM | END_HEADERS, id, &head))
            .unwrap();
    }
    for _ in 0..3 {
        c.wait_for(RST_STREAM);
    }
    let took = start.elapsed();
    assert!(took >= Duration::from_millis(500) && took < Duration::from_secs(3));
    assert_alive(&p);
}

#[test]
fn pings_do_not_keep_an_idle_connection() {
    let o = sized_origin();
    let config = tls_config(o.addr, cert()).replace("head_ms = 2000", "head_ms = 600");
    let p = start_proxy(&config, 1);
    let mut c = Raw::connect(p.tls_addr, &[]);
    let start = Instant::now();
    while c.0.write_all(&frame(PING, 0, 0, &[0; 8])).is_ok() && c.next().is_some() {
        std::thread::sleep(Duration::from_millis(50));
        assert!(start.elapsed() < Duration::from_secs(3), "still open");
    }
    assert!(start.elapsed() >= Duration::from_millis(500));
}

/// A body that disagrees with content-length must not leave bytes on the
/// upstream connection that the origin would read as another request.
#[test]
fn content_length_mismatch_does_not_smuggle() {
    let o = start_origin(|_| ok_response(b"x"));
    let p = start_proxy(&tls_config(o.addr, cert()), 1);
    let smuggled = b"GET /smuggled HTTP/1.1\r\nHost: app.test\r\n\r\n";
    for declared in ["0", "5", "20000"] {
        let mut c = Raw::connect(p.tls_addr, &[]);
        let head = request("POST", "/", &[("content-length", declared)]);
        let mut bytes = frame(HEADERS, END_HEADERS, 1, &head);
        bytes.extend(frame(DATA, END_STREAM, 1, smuggled));
        c.0.write_all(&bytes).unwrap();
        c.answered(1);
    }
    assert_alive(&p);
    for r in o.requests() {
        assert_ne!(r.target, b"/smuggled");
        assert!(!r.body.starts_with(b"GET"), "{:?}", r.head_str());
    }
}

/// `:path` ends up in an HTTP/1.1 request line.
#[test]
fn paths_that_would_split_the_request_line_are_refused() {
    let o = start_origin(|_| ok_response(b"x"));
    let p = start_proxy(&tls_config(o.addr, cert()), 1);
    for path in [
        "/a b",
        "/a HTTP/1.1\r\nX: y",
        "http://other.test/",
        "a",
        "",
        "*",
    ] {
        let mut c = Raw::connect(p.tls_addr, &[]);
        let head = request("GET", path, &[]);
        c.0.write_all(&frame(HEADERS, END_STREAM | END_HEADERS, 1, &head))
            .unwrap();
        c.answered(1);
    }
    assert_alive(&p);
    let seen: Vec<_> = o.requests().iter().map(|r| r.target.clone()).collect();
    assert_eq!(seen, [b"/1".to_vec()], "a bad path reached the origin");
}
