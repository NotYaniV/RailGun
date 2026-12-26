//! TLS termination, driven by a rustls client over blocking sockets.

mod common;

use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use common::*;
use rustls::pki_types::{CertificateDer, ServerName};
use rustls::{
    ClientConfig, ClientConnection, HandshakeKind, ProtocolVersion, RootCertStore, StreamOwned,
    SupportedProtocolVersion,
};

struct TestCert {
    der: CertificateDer<'static>,
    cert: PathBuf,
    key: PathBuf,
}

/// A fresh self-signed certificate for `app.test`, written as PEM files.
fn make_cert() -> TestCert {
    static N: AtomicUsize = AtomicUsize::new(0);
    let c = rcgen::generate_simple_self_signed(vec!["app.test".into()]).unwrap();
    let base = std::env::temp_dir().join(format!(
        "railgun-tls-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    let (cert, key) = (base.with_extension("crt"), base.with_extension("key"));
    std::fs::write(&cert, c.cert.pem()).unwrap();
    std::fs::write(&key, c.signing_key.serialize_pem()).unwrap();
    TestCert {
        der: c.cert.der().clone(),
        cert,
        key,
    }
}

fn cert() -> &'static TestCert {
    static CERT: OnceLock<TestCert> = OnceLock::new();
    CERT.get_or_init(make_cert)
}

fn tls_config(origin: SocketAddr, c: &TestCert) -> String {
    format!(
        "{}\n[tls]\nlisten = \"127.0.0.1:0\"\ncert = {:?}\nkey = {:?}\n",
        config_to(origin),
        c.cert,
        c.key
    )
}

fn client_config(
    c: &TestCert,
    versions: &[&'static SupportedProtocolVersion],
) -> Arc<ClientConfig> {
    let mut roots = RootCertStore::empty();
    roots.add(c.der.clone()).unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut config = ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(versions)
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Arc::new(config)
}

fn tls13() -> Arc<ClientConfig> {
    client_config(cert(), &[&rustls::version::TLS13])
}

type Tls = StreamOwned<ClientConnection, TcpStream>;

fn connect(addr: SocketAddr, config: &Arc<ClientConfig>) -> Tls {
    let tcp = TcpStream::connect(addr).unwrap();
    tcp.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let name = ServerName::try_from("app.test").unwrap();
    StreamOwned::new(ClientConnection::new(config.clone(), name).unwrap(), tcp)
}

fn send(c: &mut Tls, path: &str, extra: &str) {
    c.write_all(format!("GET {path} HTTP/1.1\r\nHost: app.test\r\n{extra}\r\n").as_bytes())
        .unwrap();
}

/// Read one Content-Length response; returns (head, body).
fn read_response(c: &mut Tls) -> (String, Vec<u8>) {
    let mut got = Vec::new();
    let mut tmp = [0u8; 65536];
    loop {
        let n = c.read(&mut tmp).unwrap();
        assert!(n > 0, "closed early: {:?}", String::from_utf8_lossy(&got));
        got.extend_from_slice(&tmp[..n]);
        let Some(end) = got.windows(4).position(|w| w == b"\r\n\r\n") else {
            continue;
        };
        let head = String::from_utf8(got[..end].to_vec()).unwrap();
        let len: usize = head
            .lines()
            .find_map(|l| {
                l.to_ascii_lowercase()
                    .strip_prefix("content-length: ")?
                    .parse()
                    .ok()
            })
            .expect("content-length");
        while got.len() < end + 4 + len {
            let n = c.read(&mut tmp).unwrap();
            assert!(n > 0, "body cut off");
            got.extend_from_slice(&tmp[..n]);
        }
        assert_eq!(got.len(), end + 4 + len, "bytes past the response");
        return (head, got.split_off(end + 4));
    }
}

fn sized_origin() -> Origin {
    start_origin(|r| {
        if !r.body.is_empty() {
            return ok_response(&r.body);
        }
        let n: usize = std::str::from_utf8(&r.target[1..])
            .unwrap()
            .parse()
            .unwrap();
        ok_response(&(0..n).map(|i| i as u8).collect::<Vec<_>>())
    })
}

#[test]
fn both_versions_keepalive_and_body_sizes() {
    let o = sized_origin();
    let p = start_proxy(&tls_config(o.addr, cert()), 1);
    for (v, proto) in [
        (&rustls::version::TLS13, ProtocolVersion::TLSv1_3),
        (&rustls::version::TLS12, ProtocolVersion::TLSv1_2),
    ] {
        let mut c = connect(p.tls_addr, &client_config(cert(), &[v]));
        for n in [0usize, 1, 1000, 16_384, 70_000, 1 << 20, 5] {
            send(&mut c, &format!("/{n}"), "");
            let (head, body) = read_response(&mut c);
            assert!(head.starts_with("HTTP/1.1 200"), "{head}");
            assert_eq!(body, (0..n).map(|i| i as u8).collect::<Vec<_>>(), "{n}");
        }
        assert_eq!(c.conn.protocol_version(), Some(proto));
        assert_eq!(c.conn.alpn_protocol(), Some(&b"http/1.1"[..]));
    }
    assert_eq!(o.accepted(), 1, "upstream connection is reused");
}

#[test]
fn large_request_body_arrives_intact() {
    let o = sized_origin();
    let p = start_proxy(&tls_config(o.addr, cert()), 1);
    let mut c = connect(p.tls_addr, &tls13());
    let body: Vec<u8> = (0..300_000u32).map(|i| (i % 251) as u8).collect();
    let head = format!(
        "POST /x HTTP/1.1\r\nHost: app.test\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    c.write_all(head.as_bytes()).unwrap();
    c.write_all(&body).unwrap();
    assert_eq!(read_response(&mut c).1, body);
}

#[test]
fn close_sends_close_notify() {
    let o = sized_origin();
    let p = start_proxy(&tls_config(o.addr, cert()), 1);
    for path in ["/10", "/100000"] {
        let mut c = connect(p.tls_addr, &tls13());
        send(&mut c, path, "Connection: close\r\n");
        read_response(&mut c);
        // Ok(0) is close_notify; a bare TCP close is UnexpectedEof.
        assert_eq!(c.read(&mut [0u8; 1]).unwrap(), 0);
    }
}

/// A body delimited by close is complete only if its end is authenticated.
#[test]
fn only_a_complete_until_close_body_ends_cleanly() {
    let o = start_raw_origin(|mut s| {
        let req = read_request(&mut s, &mut Vec::new()).unwrap();
        s.write_all(b"HTTP/1.1 200 OK\r\n\r\nsome body").unwrap();
        if req.target == b"/cut" {
            // Unread input makes this close a reset.
            std::thread::sleep(Duration::from_millis(100));
            let linger = socket2::SockRef::from(&s);
            linger.set_linger(Some(Duration::ZERO)).unwrap();
        }
    });
    let p = start_proxy(&tls_config(o.addr, cert()), 1);

    let mut c = connect(p.tls_addr, &tls13());
    send(&mut c, "/whole", "");
    let mut got = Vec::new();
    c.read_to_end(&mut got).expect("clean end");
    assert!(got.ends_with(b"some body"));

    let mut c = connect(p.tls_addr, &tls13());
    send(&mut c, "/cut", "");
    let err = c.read_to_end(&mut Vec::new()).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::UnexpectedEof);
}

/// Ticket keys are shared, so a client resumes on whichever worker it lands on.
#[test]
fn sessions_resume_across_workers() {
    let o = sized_origin();
    let p = start_proxy(&tls_config(o.addr, cert()), 4);
    for v in [&rustls::version::TLS13, &rustls::version::TLS12] {
        let config = client_config(cert(), &[v]);
        for i in 0..24 {
            let mut c = connect(p.tls_addr, &config);
            send(&mut c, "/5", "Connection: close\r\n");
            read_response(&mut c);
            let resumed = c.conn.handshake_kind() == Some(HandshakeKind::Resumed);
            assert_eq!(resumed, i > 0, "connection {i}");
        }
    }
    let used = p
        .metrics
        .iter()
        .filter(|m| m.accepts.load(Ordering::Relaxed) > 0)
        .count();
    // Only Linux spreads connections over a reuseport group.
    assert!(
        used > 1 || !cfg!(target_os = "linux"),
        "all connections landed on one worker"
    );
}

#[test]
fn stalled_handshake_is_cut_at_head_timeout() {
    let o = sized_origin();
    let p = start_proxy(&tls_config(o.addr, cert()), 1); // head_ms = 2000
    for first in [&b""[..], &[0x16, 0x03, 0x01, 0x02, 0x00, 0x01]] {
        let mut s = TcpStream::connect(p.tls_addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(8))).unwrap();
        s.write_all(first).unwrap();
        let start = Instant::now();
        let _ = s.read_to_end(&mut Vec::new());
        let took = start.elapsed();
        assert!(
            took > Duration::from_millis(1900) && took < Duration::from_secs(5),
            "{took:?}"
        );
    }
}

#[test]
fn garbage_is_rejected_and_service_continues() {
    let o = sized_origin();
    let p = start_proxy(&tls_config(o.addr, cert()), 1);
    for junk in [
        &b"GET / HTTP/1.1\r\nHost: app.test\r\n\r\n"[..],
        &[0xff; 5000],
        &[0x16, 0x03, 0x01, 0x00, 0x04, 1, 2, 3, 4],
    ] {
        let mut s = TcpStream::connect(p.tls_addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
        s.write_all(junk).unwrap();
        let mut reply = Vec::new();
        // Closed at once (cleanly or by reset), not left to time out.
        if let Err(e) = s.read_to_end(&mut reply) {
            assert_eq!(e.kind(), ErrorKind::ConnectionReset, "{junk:?}");
        }
        assert!(!reply.starts_with(b"HTTP/"), "answered in plaintext");
    }
    // Corrupting an established session must not be passed upstream.
    let mut c = connect(p.tls_addr, &tls13());
    send(&mut c, "/5", "");
    read_response(&mut c);
    c.sock.write_all(&[0x17, 0x03, 0x03, 0x00, 0x20]).unwrap();
    c.sock.write_all(&[0u8; 32]).unwrap();
    assert!(c.read(&mut [0u8; 1]).is_err());
    assert_eq!(o.requests().len(), 1);

    let mut c = connect(p.tls_addr, &tls13());
    send(&mut c, "/5", "");
    assert_eq!(read_response(&mut c).1.len(), 5);
}

#[test]
fn upgrade_tunnels_both_ways_at_once() {
    let o = start_raw_origin(|mut s| {
        read_request(&mut s, &mut Vec::new()).unwrap();
        s.write_all(
            b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: x\r\nConnection: Upgrade\r\n\r\n",
        )
        .unwrap();
        let mut tmp = [0u8; 65536];
        while let Ok(n) = s.read(&mut tmp) {
            if n == 0 || s.write_all(&tmp[..n]).is_err() {
                return;
            }
        }
    });
    let p = start_proxy(&tls_config(o.addr, cert()), 1);
    let mut c = connect(p.tls_addr, &tls13());
    send(&mut c, "/", "Upgrade: x\r\nConnection: Upgrade\r\n");
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let mut b = [0u8; 1];
        c.read_exact(&mut b).unwrap();
        head.push(b[0]);
    }
    assert!(head.starts_with(b"HTTP/1.1 101"));
    // 64 rounds in flight before reading any echo keeps both directions busy.
    let chunk: Vec<u8> = (0..8000u32).map(|i| (i % 241) as u8).collect();
    for _ in 0..4 {
        for _ in 0..16 {
            c.write_all(&chunk).unwrap();
        }
        for _ in 0..16 {
            let mut echo = vec![0u8; chunk.len()];
            c.read_exact(&mut echo).unwrap();
            assert_eq!(echo, chunk);
        }
    }
}

#[test]
fn burst_before_shutdown_is_served() {
    let o = sized_origin();
    let p = start_proxy(&tls_config(o.addr, cert()), 1);
    let config = tls13();
    let mut clients: Vec<Tls> = (0..40).map(|_| connect(p.tls_addr, &config)).collect();
    let stop = std::thread::spawn(move || drop(p));
    for c in &mut clients {
        send(c, "/7", "");
        assert_eq!(read_response(c).1.len(), 7);
    }
    stop.join().unwrap();
}

#[test]
fn bad_certificate_files_are_config_errors() {
    use railgun::config::Snapshot;
    let good = cert();
    let other = make_cert();
    let addr = "127.0.0.1:1".parse().unwrap();
    let with = |cert: &PathBuf, key: &PathBuf| {
        let c = TestCert {
            der: good.der.clone(),
            cert: cert.clone(),
            key: key.clone(),
        };
        Snapshot::from_toml(&tls_config(addr, &c), 1)
    };
    assert!(with(&good.cert, &good.key).is_ok());
    assert!(with(&"/nonexistent".into(), &good.key).is_err());
    assert!(
        with(&good.key, &good.key).is_err(),
        "no certificate in file"
    );
    assert!(with(&good.cert, &good.cert).is_err(), "no key in file");
    assert!(with(&good.cert, &other.key).is_err(), "key does not match");
}
