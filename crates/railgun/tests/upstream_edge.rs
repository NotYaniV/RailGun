//! Upstream misbehaviour: keepalive races, overruns, fault attribution and
//! upgrade tunnels. Ported from railgun-go's retry, framing, attribution and
//! tunnel tests.

mod common;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use common::*;

/// Answers one request per connection, advertising keep-alive, then closes:
/// every pooled connection is stale by the time it is reused.
fn treacherous_origin(posts: Arc<AtomicUsize>) -> Origin {
    start_raw_origin(move |mut s| {
        let mut pending = Vec::new();
        if let Some(r) = read_request(&mut s, &mut pending) {
            if r.method == b"POST" {
                posts.fetch_add(1, Ordering::SeqCst);
            }
            let _ = s.write_all(
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok",
            );
        }
    })
}

#[test]
fn keepalive_race_retries_idempotent_only() {
    let posts = Arc::new(AtomicUsize::new(0));
    let o = treacherous_origin(posts.clone());
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    for i in 0..6 {
        let r = c
            .get("/x")
            .unwrap_or_else(|| panic!("request {i}: no response"));
        assert_eq!(
            r.status, 200,
            "request {i}: the keepalive race reached the client"
        );
        assert_eq!(r.body, b"ok");
    }
    // The pooled connection is stale again, and the reuse check sees it: the
    // POST goes to a fresh connection, once.
    c.send(b"POST /x HTTP/1.1\r\nHost: app.test\r\nContent-Length: 7\r\n\r\npayload");
    let r = c.read(b"POST");
    assert_eq!(r.map(|r| r.status), Some(200));
    assert_eq!(posts.load(Ordering::SeqCst), 1);
}

#[test]
fn post_is_not_replayed_when_reused_connection_dies() {
    // The origin closes only after reading the POST (the race the reuse
    // check cannot see): the origin may have acted on it, so no replay.
    let posts = Arc::new(AtomicUsize::new(0));
    let seen = posts.clone();
    let o = start_raw_origin(move |mut s| {
        let mut pending = Vec::new();
        while let Some(r) = read_request(&mut s, &mut pending) {
            if r.method == b"POST" {
                seen.fetch_add(1, Ordering::SeqCst);
                return;
            }
            let _ = s.write_all(&ok_response(b"ok"));
        }
    });
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    assert_eq!(c.get("/").unwrap().status, 200);
    c.send(b"POST /x HTTP/1.1\r\nHost: app.test\r\nContent-Length: 7\r\n\r\npayload");
    assert_eq!(c.read(b"POST").map(|r| r.status), Some(502));
    assert_eq!(posts.load(Ordering::SeqCst), 1, "the POST was replayed");
    assert_eq!(o.accepted(), 1);
}

#[test]
fn retry_only_if_no_response_byte_seen() {
    let o = start_raw_origin(|mut s| {
        let mut pending = Vec::new();
        if read_request(&mut s, &mut pending).is_none() {
            return;
        }
        let _ = s.write_all(&ok_response(b"one"));
        if read_request(&mut s, &mut pending).is_none() {
            return;
        }
        let _ = s.write_all(b"HTTP/1.1 200 O"); // then dies mid-head
    });
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    assert_eq!(c.get("/").unwrap().body, b"one");
    assert_eq!(c.get("/").unwrap().status, 502);
    assert_eq!(o.accepted(), 1, "retried after response bytes were seen");
}

#[test]
fn origin_overrun_is_not_pooled() {
    let o = start_raw_origin(|mut s| {
        let mut pending = Vec::new();
        while read_request(&mut s, &mut pending).is_some() {
            if s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhelloEXTRA")
                .is_err()
            {
                return;
            }
        }
    });
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    for _ in 0..3 {
        let r = c.get("/").unwrap();
        assert_eq!((r.status, r.body.as_slice()), (200, &b"hello"[..]));
    }
    assert_eq!(o.accepted(), 3, "an overrunning connection was reused");
}

#[test]
fn client_fault_not_blamed_on_upstream() {
    let a = start_origin(|_| ok_response(b"a"));
    let b = start_origin(|_| ok_response(b"b"));
    let cfg = config_to(a.addr).replace(
        &format!("[\"{}\"]", a.addr),
        &format!("[\"{}\", \"{}\"]", a.addr, b.addr),
    );
    let p = start_proxy(&cfg, 1);
    {
        // Promise 100 bytes, send 10, vanish.
        let mut c = Client::connect(p.addr);
        c.send(b"POST / HTTP/1.1\r\nHost: app.test\r\nContent-Length: 100\r\n\r\n0123456789");
    }
    std::thread::sleep(Duration::from_millis(100));
    for _ in 0..4 {
        assert_eq!(Client::connect(p.addr).get("/").unwrap().status, 200);
    }
    let gets = |o: &Origin| o.requests().iter().filter(|r| r.method == b"GET").count();
    assert!(
        gets(&a) > 0 && gets(&b) > 0,
        "a member was taken out of rotation for a client's fault (a={}, b={})",
        gets(&a),
        gets(&b)
    );
}

const UPGRADE: &[u8] =
    b"GET /ws HTTP/1.1\r\nHost: app.test\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n";
const SWITCHING: &[u8] =
    b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n";

fn raw_client(addr: std::net::SocketAddr) -> TcpStream {
    let s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s
}

/// Read from `s` into `got` until `got` ends with `want`.
fn read_until(s: &mut TcpStream, got: &mut Vec<u8>, want: &[u8]) {
    let mut tmp = [0u8; 4096];
    while !got.ends_with(want) {
        let n = s.read(&mut tmp).expect("tunnel stalled");
        assert!(
            n > 0,
            "tunnel closed early; got {:?}",
            String::from_utf8_lossy(got)
        );
        got.extend_from_slice(&tmp[..n]);
    }
}

#[test]
fn websocket_upgrade_tunnels_both_directions() {
    let o = start_raw_origin(|mut s| {
        let mut pending = Vec::new();
        let r = read_request(&mut s, &mut pending).unwrap();
        assert!(
            r.head_str()
                .to_ascii_lowercase()
                .contains("upgrade: websocket")
        );
        let mut first = SWITCHING.to_vec();
        first.extend_from_slice(b"hello"); // server bytes in the same write as the 101
        s.write_all(&first).unwrap();
        s.write_all(&pending).unwrap(); // echo client bytes sent with the request
        let mut tmp = [0u8; 4096];
        loop {
            match s.read(&mut tmp) {
                Ok(0) | Err(_) => return,
                Ok(n) => s.write_all(&tmp[..n]).unwrap(),
            }
        }
    });
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = raw_client(p.addr);
    let mut req = UPGRADE.to_vec();
    req.extend_from_slice(b"early"); // client bytes in the same write as the request
    c.write_all(&req).unwrap();
    let mut got = Vec::new();
    read_until(&mut c, &mut got, b"helloearly");
    let text = String::from_utf8_lossy(&got).to_string();
    assert!(text.starts_with("HTTP/1.1 101"), "{text}");
    assert!(
        text.to_ascii_lowercase().contains("upgrade: websocket"),
        "{text}"
    );
    for msg in [&b"ping"[..], b"pong-pong", &[7u8; 100_000][..]] {
        c.write_all(msg).unwrap();
        let mut echo = Vec::new();
        read_until(&mut c, &mut echo, msg);
        assert_eq!(echo, msg);
    }
}

#[test]
fn tunnel_releases_when_origin_closes_first() {
    let o = start_raw_origin(|mut s| {
        let mut pending = Vec::new();
        read_request(&mut s, &mut pending).unwrap();
        s.write_all(SWITCHING).unwrap();
        std::thread::sleep(Duration::from_millis(100));
    });
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = raw_client(p.addr);
    c.write_all(UPGRADE).unwrap();
    let mut got = Vec::new();
    read_until(&mut c, &mut got, b"\r\n\r\n");
    let mut tmp = [0u8; 64];
    match c.read(&mut tmp) {
        Ok(0) => {}
        other => panic!("client not released after origin closed: {other:?}"),
    }
}

/// Like Node/Apache/gunicorn: an idle keepalive connection is closed after a
/// short timeout (here 150 ms), well before the proxy's pool_idle_ms.
fn short_keepalive_origin() -> Origin {
    start_raw_origin(|mut s| {
        s.set_read_timeout(Some(Duration::from_millis(150)))
            .unwrap();
        let mut pending = Vec::new();
        while read_request(&mut s, &mut pending).is_some() {
            if s.write_all(&ok_response(b"ok")).is_err() {
                return;
            }
        }
    })
}

#[test]
fn post_after_origin_closed_idle_connection_succeeds() {
    let o = short_keepalive_origin();
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    assert_eq!(c.get("/").unwrap().status, 200);
    std::thread::sleep(Duration::from_millis(400)); // origin has closed the pooled conn
    c.send(b"POST / HTTP/1.1\r\nHost: app.test\r\nContent-Length: 7\r\n\r\npayload");
    assert_eq!(c.read(b"POST").map(|r| r.status), Some(200));
}

#[test]
fn late_overrun_is_not_pooled() {
    // The extra bytes arrive in a later segment and form a valid response:
    // pooled, they would be served to the next request (response poisoning).
    let o = start_raw_origin(|mut s| {
        let mut pending = Vec::new();
        while read_request(&mut s, &mut pending).is_some() {
            let _ = s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello");
            std::thread::sleep(Duration::from_millis(50));
            let _ = s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nevil");
        }
    });
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    assert_eq!(c.get("/").unwrap().body, b"hello");
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(
        c.get("/").unwrap().body,
        b"hello",
        "served the origin's overrun"
    );
    assert_eq!(o.accepted(), 2);
}

#[test]
fn slow_small_body_does_not_hold_upstream() {
    let o = start_origin(|_| ok_response(b"ok"));
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    c.send(b"POST / HTTP/1.1\r\nHost: app.test\r\nContent-Length: 10\r\n\r\n01234");
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(
        o.accepted(),
        0,
        "an upstream connection waits on a trickled body"
    );
    c.send(b"56789");
    assert_eq!(c.read(b"POST").map(|r| r.status), Some(200));
    assert_eq!(o.requests()[0].body, b"0123456789");
}

#[test]
fn no_retry_after_forwarded_1xx() {
    // A 1xx is a response byte the client has seen: replaying would answer
    // twice (and the head is no longer there to replay).
    let o = start_raw_origin(|mut s| {
        let mut pending = Vec::new();
        if read_request(&mut s, &mut pending).is_none() {
            return;
        }
        let _ = s.write_all(&ok_response(b"one"));
        if read_request(&mut s, &mut pending).is_some() {
            let _ = s.write_all(b"HTTP/1.1 103 Early Hints\r\nLink: </a>\r\n\r\n");
        }
    });
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    assert_eq!(c.get("/").unwrap().body, b"one");
    c.s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    c.send(b"GET / HTTP/1.1\r\nHost: app.test\r\n\r\n");
    assert_eq!(c.read(b"GET").map(|r| r.status), Some(103));
    assert_eq!(c.read(b"GET").map(|r| r.status), Some(502));
    assert_eq!(o.accepted(), 1, "retried after a forwarded 1xx");
}
