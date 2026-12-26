//! The HTTP/1.1 exchange loop, end to end through a real proxy worker.
//! Cases ported from railgun-go internal/proxy tests where noted.
mod common;

use std::io::{Read, Write};
use std::time::Duration;

use common::{Client, config_to, ok_response, start_origin, start_proxy, start_raw_origin};

fn echo_path() -> common::Origin {
    start_origin(|r| ok_response(&r.target))
}

#[test]
fn basic_get() {
    let o = echo_path();
    let p = start_proxy(&config_to(o.addr), 1);
    let r = Client::connect(p.addr).get("/hello").unwrap();
    assert_eq!(r.status, 200);
    assert_eq!(r.body, b"/hello");
}

#[test]
fn keepalive_reuses_upstream() {
    let o = echo_path();
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    for i in 0..5 {
        assert_eq!(
            c.get(&format!("/{i}")).unwrap().body,
            format!("/{i}").as_bytes()
        );
    }
    let mut c2 = Client::connect(p.addr);
    assert_eq!(c2.get("/x").unwrap().status, 200);
    assert_eq!(
        o.accepted(),
        1,
        "one pooled upstream connection serves both clients"
    );
}

#[test]
fn body_sizes_0_1_1k_64k_1m_exact() {
    let o = start_origin(|r| {
        let n: usize = std::str::from_utf8(&r.target[1..])
            .unwrap()
            .parse()
            .unwrap();
        let body: Vec<u8> = (0..n).map(|i| (i % 251) as u8).collect();
        ok_response(&body)
    });
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    for n in [0usize, 1, 1024, 65536, 1 << 20] {
        let r = c.get(&format!("/{n}")).unwrap();
        assert_eq!(r.body.len(), n);
        assert!(
            r.body
                .iter()
                .enumerate()
                .all(|(i, &b)| b == (i % 251) as u8),
            "size {n} corrupted"
        );
    }
}

#[test]
fn chunked_response_relayed() {
    let o = start_origin(|_| {
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n".to_vec()
    });
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    let r = c.get("/").unwrap();
    assert!(
        r.head
            .to_ascii_lowercase()
            .contains("transfer-encoding: chunked")
    );
    assert_eq!(common::dechunk(&r.body), b"hello world");
    assert_eq!(
        c.get("/again").unwrap().status,
        200,
        "keepalive survives a chunked response"
    );
}

#[test]
fn request_body_content_length() {
    let o = start_origin(|r| ok_response(&r.body));
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    c.send(b"POST / HTTP/1.1\r\nHost: app.test\r\nContent-Length: 11\r\n\r\nhello world");
    assert_eq!(c.read(b"POST").unwrap().body, b"hello world");
    let seen = o.requests();
    assert_eq!(
        seen[0]
            .head_str()
            .to_ascii_lowercase()
            .matches("content-length:")
            .count(),
        1
    );
}

#[test]
fn chunked_request_body_across_many_reads() {
    let o = start_origin(|r| ok_response(&common::dechunk(&r.body)));
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    c.send(b"POST / HTTP/1.1\r\nHost: app.test\r\nTransfer-Encoding: chunked\r\n\r\n");
    for piece in [
        &b"5\r\nhel"[..],
        b"lo\r\n",
        b"6\r",
        b"\n wor",
        b"ld\r\n0\r",
        b"\n\r\n",
    ] {
        std::thread::sleep(Duration::from_millis(20));
        c.send(piece);
    }
    assert_eq!(c.read(b"POST").unwrap().body, b"hello world");
    assert_eq!(c.get("/after").unwrap().status, 200);
}

#[test]
fn head_has_no_body() {
    // HEAD gets the length without the body; the follow-up GET gets both.
    let o = start_origin(|r| match r.method.as_slice() {
        b"HEAD" => b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n".to_vec(),
        _ => ok_response(b"after"),
    });
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    c.send(b"HEAD / HTTP/1.1\r\nHost: app.test\r\n\r\n");
    let r = c.read(b"HEAD").unwrap();
    assert!(r.head.contains("Content-Length: 5"));
    assert!(r.body.is_empty());
    // The connection must still be in sync: no phantom 5-byte body.
    assert_eq!(c.get("/next").unwrap().body, b"after");
}

#[test]
fn bodyless_statuses_204_304() {
    let o = start_origin(|r| match r.target.as_slice() {
        b"/204" => b"HTTP/1.1 204 No Content\r\n\r\n".to_vec(),
        _ => b"HTTP/1.1 304 Not Modified\r\nContent-Length: 10\r\n\r\n".to_vec(),
    });
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    assert_eq!(c.get("/204").unwrap().status, 204);
    assert_eq!(c.get("/304").unwrap().status, 304);
    assert_eq!(c.get("/204").unwrap().status, 204);
}

#[test]
fn unknown_host_502() {
    let o = echo_path();
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    c.send(b"GET / HTTP/1.1\r\nHost: other.test\r\n\r\n");
    assert_eq!(c.read(b"GET").unwrap().status, 502);
    assert_eq!(o.accepted(), 0);
}

#[test]
fn http10_without_host_is_400() {
    let o = echo_path();
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    c.send(b"GET / HTTP/1.0\r\n\r\n");
    assert_eq!(c.read(b"GET").unwrap().status, 400);
}

#[test]
fn connect_method_405() {
    let o = echo_path();
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    c.send(b"CONNECT app.test:443 HTTP/1.1\r\nHost: app.test\r\n\r\n");
    assert_eq!(c.read(b"CONNECT").unwrap().status, 405);
    assert_eq!(o.accepted(), 0);
}

#[test]
fn smuggling_requests_rejected_400() {
    let o = echo_path();
    let p = start_proxy(&config_to(o.addr), 1);
    for req in [
        &b"POST / HTTP/1.1\r\nHost: app.test\r\nContent-Length: 3\r\nTransfer-Encoding: chunked\r\n\r\n"[..],
        b"POST / HTTP/1.1\r\nHost: app.test\r\nContent-Length: 3\r\nContent-Length: 4\r\n\r\n",
        b"GET / HTTP/1.1\r\nHost: app.test\r\nX: a\r\n b\r\n\r\n",
        b"GET / HTTP/1.1\nHost: app.test\n\n",
    ] {
        let mut c = Client::connect(p.addr);
        c.send(req);
        let r = c.read(b"GET").unwrap();
        assert_eq!(r.status, 400, "{}", String::from_utf8_lossy(req));
        assert!(c.is_closed(), "connection must close after a framing error");
    }
    assert_eq!(o.accepted(), 0, "nothing smuggled reaches the origin");
}

#[test]
fn oversized_head_431() {
    let o = echo_path();
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    let big = format!(
        "GET / HTTP/1.1\r\nHost: app.test\r\nX-Big: {}\r\n\r\n",
        "a".repeat(20_000)
    );
    let _ = c.s.write_all(big.as_bytes());
    assert_eq!(c.read(b"GET").unwrap().status, 431);
}

#[test]
fn pipelined_requests_are_served_in_order() {
    let o = echo_path();
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    c.send(b"GET /1 HTTP/1.1\r\nHost: app.test\r\n\r\nGET /2 HTTP/1.1\r\nHost: app.test\r\n\r\nPOST /3 HTTP/1.1\r\nHost: app.test\r\nContent-Length: 2\r\n\r\nxyGET /4 HTTP/1.1\r\nHost: app.test\r\n\r\n");
    for (m, want) in [
        (&b"GET"[..], "/1"),
        (b"GET", "/2"),
        (b"POST", "/3"),
        (b"GET", "/4"),
    ] {
        assert_eq!(c.read(m).unwrap().body, want.as_bytes());
    }
}

#[test]
fn expect_100_continue_relayed_before_body() {
    let o = start_raw_origin(|mut s| {
        let mut pending = Vec::new();
        let mut tmp = [0u8; 4096];
        // Read the head only, answer 100, then read the body.
        while !pending.windows(4).any(|w| w == b"\r\n\r\n") {
            let n = s.read(&mut tmp).unwrap();
            pending.extend_from_slice(&tmp[..n]);
        }
        s.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").unwrap();
        let mut body = [0u8; 5];
        let already =
            pending.len() - (pending.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4);
        assert_eq!(already, 0, "body must not be sent before 100");
        s.read_exact(&mut body).unwrap();
        s.write_all(&ok_response(&body)).unwrap();
    });
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    c.send(
        b"POST / HTTP/1.1\r\nHost: app.test\r\nExpect: 100-continue\r\nContent-Length: 5\r\n\r\n",
    );
    let interim = c.read(b"POST").unwrap();
    assert_eq!(interim.status, 100);
    c.send(b"hello");
    assert_eq!(c.read(b"POST").unwrap().body, b"hello");
}

#[test]
fn truncated_upstream_body_closes_client() {
    let o = start_raw_origin(|mut s| {
        let mut pending = Vec::new();
        common::read_request(&mut s, &mut pending);
        s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nshort")
            .unwrap();
    });
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    assert!(
        c.get("/").is_none(),
        "a truncated body must not look complete"
    );
}

#[test]
fn silent_upstream_is_504() {
    let o = start_raw_origin(|mut s| {
        let mut pending = Vec::new();
        common::read_request(&mut s, &mut pending);
        std::thread::sleep(Duration::from_secs(6)); // never answers in time
    });
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    assert_eq!(c.get("/").unwrap().status, 504);
}

#[test]
fn until_close_response_ends_for_client() {
    let o = start_raw_origin(|mut s| {
        let mut pending = Vec::new();
        common::read_request(&mut s, &mut pending);
        s.write_all(b"HTTP/1.1 200 OK\r\n\r\nstream until close")
            .unwrap();
    });
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    let r = c.get("/").unwrap();
    assert_eq!(r.body, b"stream until close");
}

#[test]
fn client_abort_mid_body_discards_upstream() {
    let o = start_origin(|_| ok_response(&vec![b'z'; 8 << 20]));
    let p = start_proxy(&config_to(o.addr), 1);
    {
        let mut c = Client::connect(p.addr);
        c.send(b"GET /big HTTP/1.1\r\nHost: app.test\r\n\r\n");
        let mut some = [0u8; 1024];
        c.s.read_exact(&mut some).unwrap();
    } // client gone mid-body
    std::thread::sleep(Duration::from_millis(200));
    // The next request must not be answered with the tail of the aborted body.
    let mut c = Client::connect(p.addr);
    c.send(b"GET /small HTTP/1.1\r\nHost: app.test\r\n\r\n");
    let r = c.read(b"GET").unwrap();
    assert_eq!(r.status, 200);
    assert_eq!(r.body.len(), 8 << 20);
    assert_eq!(
        o.accepted(),
        2,
        "the aborted upstream connection was not pooled"
    );
}

#[test]
fn connection_named_headers_not_forwarded() {
    let o = echo_path();
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    c.send(b"GET / HTTP/1.1\r\nHost: app.test\r\nConnection: X-Secret\r\nX-Secret: 1\r\nKeep-Alive: 5\r\n\r\n");
    assert_eq!(c.read(b"GET").unwrap().status, 200);
    let head = o.requests()[0].head_str().to_ascii_lowercase();
    assert!(!head.contains("x-secret"), "{head}");
    assert!(!head.contains("keep-alive: 5"), "{head}");
    assert!(head.contains("connection: keep-alive"), "{head}");
}

#[test]
fn client_connection_close_is_honoured() {
    let o = echo_path();
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    c.send(b"GET / HTTP/1.1\r\nHost: app.test\r\nConnection: close\r\n\r\n");
    let r = c.read(b"GET").unwrap();
    assert!(r.head.to_ascii_lowercase().contains("connection: close"));
    assert!(c.is_closed());
}

#[test]
fn concurrent_200_clients() {
    let o = echo_path();
    let p = start_proxy(&config_to(o.addr), 2);
    let addr = p.addr;
    let threads: Vec<_> = (0..200)
        .map(|i| {
            std::thread::spawn(move || {
                let mut c = Client::connect(addr);
                for j in 0..5 {
                    let path = format!("/{i}/{j}");
                    assert_eq!(c.get(&path).unwrap().body, path.as_bytes());
                }
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
}

#[test]
fn trickled_head_is_cut_at_head_timeout() {
    // head_ms = 2000 in config_to bounds the whole head, not each read: one
    // byte every 100 ms must not keep the connection alive past it.
    let o = start_origin(|_| ok_response(b"x"));
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    let started = std::time::Instant::now();
    let head = [b'a'; 200];
    c.s.write_all(b"GET / HTTP/1.1\r\nHost: app.test\r\nX-Slow: ")
        .unwrap();
    for b in head {
        if c.s.write_all(&[b]).is_err() || started.elapsed() > Duration::from_secs(5) {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    // Still inside the trickle (no idle gap): the proxy must already be gone.
    // (macOS refuses socket options on a reset socket: that is a close too.)
    let _ = c.s.set_read_timeout(Some(Duration::from_millis(300)));
    let mut b = [0u8; 1];
    match c.s.read(&mut b) {
        Ok(0) => {}
        Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => {}
        other => panic!("a trickled head outlived head_ms: {other:?}"),
    }
}

#[test]
fn shutdown_with_many_idle_connections_completes() {
    // Clients and the in-process origin share this process's descriptors
    // (~2000): lift the soft limit as the binary does (containers default 1024).
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
    let lim = getrlimit(Resource::Nofile);
    let want = lim.maximum.unwrap_or(10240).min(10240);
    if lim.current.is_some_and(|c| c < want) {
        let _ = setrlimit(
            Resource::Nofile,
            Rlimit {
                current: Some(want),
                maximum: lim.maximum,
            },
        );
    }
    let o = start_origin(|_| ok_response(b"x"));
    let p = start_proxy(&config_to(o.addr), 1);
    let mut clients: Vec<Client> = (0..1000).map(|_| Client::connect(p.addr)).collect();
    for c in &mut clients {
        c.send(b"GET / HTTP/1.1\r\nHost: app.test\r\n\r\n");
    }
    for c in &mut clients {
        assert_eq!(c.read(b"GET").unwrap().status, 200);
    }
    // 1000 idle keepalive connections now wait for their next request.
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        drop(p);
        let _ = tx.send(());
    });
    assert!(
        rx.recv_timeout(Duration::from_secs(10)).is_ok(),
        "shutdown hung with idle connections"
    );
}

#[test]
fn absolute_form_routes_by_authority_and_forwards_origin_form() {
    let o = start_origin(|_| ok_response(b"x"));
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    // Host says one vhost, the target another: the target's authority wins
    // (RFC 9112 3.2.2) and is what the origin sees, in origin form.
    c.send(b"GET http://app.test/x?y=1 HTTP/1.1\r\nHost: other.test\r\n\r\n");
    assert_eq!(c.read(b"GET").unwrap().status, 200);
    c.send(b"GET HTTP://APP.TEST HTTP/1.1\r\nHost: app.test\r\n\r\n");
    assert_eq!(c.read(b"GET").unwrap().status, 200);
    let seen = o.requests();
    assert_eq!(seen[0].target, b"/x?y=1");
    let head = seen[0].head_str().to_ascii_lowercase();
    assert!(
        head.contains("host: app.test\r\n") && !head.contains("other.test"),
        "{head}"
    );
    assert_eq!(seen[1].target, b"/");
    // Userinfo in the authority is refused.
    let mut c = Client::connect(p.addr);
    c.send(b"GET http://evil@app.test/ HTTP/1.1\r\nHost: app.test\r\n\r\n");
    assert_eq!(c.read(b"GET").unwrap().status, 400);
}

#[test]
fn connection_host_does_not_strip_host() {
    let o = start_origin(|_| ok_response(b"x"));
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    c.send(b"GET / HTTP/1.1\r\nHost: app.test\r\nConnection: Host\r\n\r\n");
    assert_eq!(c.read(b"GET").unwrap().status, 200);
    let head = o.requests()[0].head_str().to_ascii_lowercase();
    assert!(head.contains("host: app.test\r\n"), "{head}");
}

#[test]
fn connection_content_length_does_not_strip_framing() {
    let o = start_origin(|_| {
        b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: Content-Length\r\n\r\nhello".to_vec()
    });
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    let r = c.get("/").unwrap();
    assert!(r.head.contains("Content-Length: 5"), "{}", r.head);
    assert_eq!(r.body, b"hello");
    assert_eq!(c.get("/").unwrap().body, b"hello");
}

#[test]
fn http10_client_gets_dechunked_body_and_no_1xx() {
    let o = start_origin(|_| {
        b"HTTP/1.1 103 Early Hints\r\nLink: </a>\r\n\r\nHTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n".to_vec()
    });
    let p = start_proxy(&config_to(o.addr), 1);
    let mut c = Client::connect(p.addr);
    c.send(b"GET / HTTP/1.0\r\nHost: app.test\r\nConnection: keep-alive\r\n\r\n");
    let mut raw = Vec::new();
    c.s.read_to_end(&mut raw).unwrap(); // the proxy must close to end the body
    let text = String::from_utf8_lossy(&raw).to_string();
    assert!(
        text.starts_with("HTTP/1.1 200"),
        "1xx sent to an HTTP/1.0 client: {text}"
    );
    assert!(!text.to_ascii_lowercase().contains("chunked"), "{text}");
    assert!(text.ends_with("\r\n\r\nhello world"), "{text}");
}

/// Shutdown right after a burst of connections: whether each was already
/// accepted, completed by the ring but not picked up yet, or still queued on
/// the listener, its request is answered rather than reset.
#[test]
fn burst_before_shutdown_is_served() {
    let o = echo_path();
    for _ in 0..20 {
        let p = start_proxy(&config_to(o.addr), 1);
        let mut clients: Vec<Client> = (0..50)
            .map(|_| {
                let mut c = Client::connect(p.addr);
                c.send(b"GET /x HTTP/1.1\r\nHost: app.test\r\n\r\n");
                c
            })
            .collect();
        let stop = std::thread::spawn(move || drop(p));
        for (i, c) in clients.iter_mut().enumerate() {
            assert_eq!(c.read(b"GET").map(|r| r.status), Some(200), "client {i}");
        }
        stop.join().unwrap();
    }
}

/// The proxy closes with client bytes still unread, which resets the
/// connection; the response must be fully delivered before that.
#[test]
fn closing_response_survives_unread_input() {
    let body = vec![b'r'; 3000];
    let o = start_origin(move |_| ok_response(&body));
    let p = start_proxy(&config_to(o.addr), 1);
    for _ in 0..50 {
        let mut c = Client::connect(p.addr);
        let mut req = b"GET / HTTP/1.1\r\nHost: app.test\r\nConnection: close\r\n\r\n".to_vec();
        req.extend_from_slice(&[b'j'; 60_000]);
        c.send(&req);
        let r = c.read(b"GET").expect("complete response");
        assert_eq!((r.status, r.body.len()), (200, 3000));
    }
}

/// Every way a response can be the last on its connection ends the stream.
#[test]
fn close_ends_the_stream_for_every_framing() {
    let o = start_origin(|r| match r.target.as_slice() {
        b"/empty" => ok_response(b""),
        b"/chunked" => {
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\n\r\n".to_vec()
        }
        b"/204" => b"HTTP/1.1 204 No Content\r\n\r\n".to_vec(),
        b"/big" => ok_response(&vec![b'b'; 1 << 20]),
        _ => ok_response(b"small"),
    });
    let p = start_proxy(&config_to(o.addr), 1);
    for (path, len) in [
        ("/small", 5),
        ("/empty", 0),
        ("/chunked", 13),
        ("/204", 0),
        ("/big", 1 << 20),
    ] {
        let mut c = Client::connect(p.addr);
        c.send(
            format!("GET {path} HTTP/1.1\r\nHost: app.test\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        );
        assert_eq!(c.read(b"GET").expect(path).body.len(), len, "{path}");
        assert!(c.is_closed(), "{path}");
    }
}
