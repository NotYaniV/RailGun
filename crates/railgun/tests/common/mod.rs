//! Shared helpers for integration tests: an in-process proxy and test origins.
#![allow(dead_code)]

use std::net::SocketAddr;
use std::sync::Arc;

use railgun::config::{SharedConfig, Snapshot};
use railgun::listener::bind_reuseport;
use railgun::metrics::CoreMetrics;
use railgun::worker::{WorkerHandle, spawn_worker};

pub struct TestProxy {
    pub addr: SocketAddr,
    /// Meaningful only if the configuration has a `[tls]` section.
    pub tls_addr: SocketAddr,
    pub config: Arc<SharedConfig>,
    pub metrics: Vec<Arc<CoreMetrics>>,
    workers: Vec<WorkerHandle>,
}

impl Drop for TestProxy {
    fn drop(&mut self) {
        for w in &self.workers {
            let _ = w.shutdown.send(());
        }
        for w in self.workers.drain(..) {
            let _ = w.join.join();
        }
    }
}

/// Start `workers` in-process workers sharing one reuseport port on 127.0.0.1.
/// `config_toml`'s `listen` is ignored; an ephemeral port is used.
pub fn start_proxy(config_toml: &str, workers: usize) -> TestProxy {
    start_proxy_with(config_toml, workers, 64)
}

/// `start_proxy` with latency sampled for 1 in `sample_every` requests (0: off).
pub fn start_proxy_with(config_toml: &str, workers: usize, sample_every: u64) -> TestProxy {
    let snapshot = Snapshot::from_toml(config_toml, 1).expect("test config");
    let config = Arc::new(SharedConfig::new(snapshot));
    let first = bind_reuseport("127.0.0.1:0".parse().unwrap(), 1024).unwrap();
    let addr = first.local_addr().unwrap();
    let mut listeners = vec![first];
    for _ in 1..workers {
        listeners.push(bind_reuseport(addr, 1024).unwrap());
    }
    let mut tls_listeners = Vec::new();
    let mut tls_addr = "127.0.0.1:0".parse().unwrap();
    for _ in 0..workers {
        let l = bind_reuseport(tls_addr, 1024).unwrap();
        tls_addr = l.local_addr().unwrap();
        tls_listeners.push(l);
    }
    let mut handles = Vec::new();
    let mut metrics = Vec::new();
    for (l, tls) in listeners.into_iter().zip(tls_listeners) {
        let m = Arc::new(CoreMetrics::new(sample_every));
        metrics.push(m.clone());
        // CPU 0 for every worker keeps tests independent of the host's cores.
        handles.push(spawn_worker(Some(0), l, Some(tls), config.clone(), m).unwrap());
    }
    TestProxy {
        addr,
        tls_addr,
        config,
        metrics,
        workers: handles,
    }
}

pub const NO_ROUTES: &str = r#"
[server]
listen = "127.0.0.1:0"
admin = "127.0.0.1:0"
"#;

/// A TCP server that accepts and holds connections, counting them.
pub fn start_counting_origin() -> (SocketAddr, Arc<std::sync::atomic::AtomicUsize>) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let c = count.clone();
    std::thread::spawn(move || {
        let mut held = Vec::new();
        for s in l.incoming().flatten() {
            c.fetch_add(1, Ordering::SeqCst);
            held.push(s);
        }
    });
    (addr, count)
}

/// An address nothing listens on (connections are refused).
pub fn dead_addr() -> SocketAddr {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap()
}

// ---------------------------------------------------------------------------
// HTTP test origins and clients (blocking std::net; independent of the proxy).

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use railgun_http::{BodyFraming, ChunkScanner, parse_request, parse_response};

/// One request as an origin received it.
#[derive(Clone, Debug)]
pub struct RequestSeen {
    pub head: Vec<u8>,
    pub body: Vec<u8>,
    pub method: Vec<u8>,
    pub target: Vec<u8>,
}

impl RequestSeen {
    pub fn head_str(&self) -> String {
        String::from_utf8_lossy(&self.head).into_owned()
    }
}

pub struct Origin {
    pub addr: SocketAddr,
    pub accepted: Arc<AtomicUsize>,
    pub seen: Arc<Mutex<Vec<RequestSeen>>>,
}

impl Origin {
    pub fn accepted(&self) -> usize {
        self.accepted.load(Ordering::SeqCst)
    }
    pub fn requests(&self) -> Vec<RequestSeen> {
        self.seen.lock().unwrap().clone()
    }
}

/// Read one HTTP request (head + body) from `s`. `None` on clean EOF.
pub fn read_request(s: &mut TcpStream, pending: &mut Vec<u8>) -> Option<RequestSeen> {
    let mut tmp = [0u8; 65536];
    let (n, h) = loop {
        if let Ok(Some(v)) = parse_request(pending) {
            break v;
        }
        let r = s.read(&mut tmp).ok()?;
        if r == 0 {
            return None;
        }
        pending.extend_from_slice(&tmp[..r]);
    };
    let head = pending[..n].to_vec();
    let method = h.method.get(pending).to_vec();
    let target = h.target.get(pending).to_vec();
    pending.drain(..n);
    let mut body = Vec::new();
    match h.framing {
        BodyFraming::Length(len) => {
            while (pending.len() as u64) < len {
                let r = s.read(&mut tmp).ok()?;
                if r == 0 {
                    return None;
                }
                pending.extend_from_slice(&tmp[..r]);
            }
            body = pending.drain(..len as usize).collect();
        }
        BodyFraming::Chunked => {
            let mut sc = ChunkScanner::default();
            loop {
                let (used, done) = sc.scan(pending).ok()?;
                body.extend(pending.drain(..used));
                if done {
                    break;
                }
                let r = s.read(&mut tmp).ok()?;
                if r == 0 {
                    return None;
                }
                pending.extend_from_slice(&tmp[..r]);
            }
        }
        _ => {}
    }
    Some(RequestSeen {
        head,
        body,
        method,
        target,
    })
}

/// An HTTP origin: `handler` maps each request to raw response bytes. The
/// connection is closed after a response containing `Connection: close`.
pub fn start_origin(handler: impl Fn(&RequestSeen) -> Vec<u8> + Send + Sync + 'static) -> Origin {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let handler = Arc::new(handler);
    let (a, sn) = (accepted.clone(), seen.clone());
    std::thread::spawn(move || {
        for s in l.incoming().flatten() {
            a.fetch_add(1, Ordering::SeqCst);
            let (handler, sn) = (handler.clone(), sn.clone());
            std::thread::spawn(move || {
                let mut s = s;
                let mut pending = Vec::new();
                while let Some(req) = read_request(&mut s, &mut pending) {
                    sn.lock().unwrap().push(req.clone());
                    let resp = handler(&req);
                    if s.write_all(&resp).is_err() {
                        return;
                    }
                    if String::from_utf8_lossy(&resp)
                        .to_ascii_lowercase()
                        .contains("connection: close")
                    {
                        return;
                    }
                }
            });
        }
    });
    Origin {
        addr,
        accepted,
        seen,
    }
}

/// An origin that hands each raw connection to `f` (for misbehaving origins).
pub fn start_raw_origin(f: impl Fn(TcpStream) + Send + Sync + 'static) -> Origin {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let f = Arc::new(f);
    let a = accepted.clone();
    std::thread::spawn(move || {
        for s in l.incoming().flatten() {
            a.fetch_add(1, Ordering::SeqCst);
            let f = f.clone();
            std::thread::spawn(move || f(s));
        }
    });
    Origin {
        addr,
        accepted,
        seen: Arc::default(),
    }
}

pub fn ok_response(body: &[u8]) -> Vec<u8> {
    let mut r = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len()).into_bytes();
    r.extend_from_slice(body);
    r
}

/// Proxy config routing `app.test` to `origin`.
pub fn config_to(origin: SocketAddr) -> String {
    format!(
        r#"
[server]
listen = "127.0.0.1:0"
admin = "127.0.0.1:0"

[[upstream]]
name = "app"
addrs = ["{origin}"]

[[route]]
host = "app.test"
upstream = "app"

[timeouts]
head_ms = 2000
idle_ms = 5000
upstream_ms = 3000
write_ms = 3000
"#
    )
}

#[derive(Debug)]
pub struct Response {
    pub status: u16,
    pub head: String,
    pub body: Vec<u8>,
}

/// A client connection to the proxy with response reading.
pub struct Client {
    pub s: TcpStream,
    pending: Vec<u8>,
}

impl Client {
    pub fn connect(addr: SocketAddr) -> Client {
        let s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        Client {
            s,
            pending: Vec::new(),
        }
    }

    pub fn send(&mut self, bytes: &[u8]) {
        self.s.write_all(bytes).unwrap();
    }

    /// Read one response to a request with `method`. `None` if the connection
    /// closed (or timed out) before a complete response arrived.
    pub fn read(&mut self, method: &[u8]) -> Option<Response> {
        let mut tmp = [0u8; 65536];
        let (n, h) = loop {
            if let Ok(Some(v)) = parse_response(&self.pending) {
                break v;
            }
            let r = self.s.read(&mut tmp).ok()?;
            if r == 0 {
                return None;
            }
            self.pending.extend_from_slice(&tmp[..r]);
        };
        let head = String::from_utf8_lossy(&self.pending[..n]).into_owned();
        self.pending.drain(..n);
        let mut body = Vec::new();
        match h.framing(method) {
            BodyFraming::None => {}
            BodyFraming::Length(len) => {
                while (self.pending.len() as u64) < len {
                    let r = self.s.read(&mut tmp).ok()?;
                    if r == 0 {
                        return None;
                    }
                    self.pending.extend_from_slice(&tmp[..r]);
                }
                body = self.pending.drain(..len as usize).collect();
            }
            BodyFraming::Chunked => {
                let mut sc = ChunkScanner::default();
                loop {
                    let (used, done) = sc.scan(&self.pending).ok()?;
                    body.extend(self.pending.drain(..used));
                    if done {
                        break;
                    }
                    let r = self.s.read(&mut tmp).ok()?;
                    if r == 0 {
                        return None;
                    }
                    self.pending.extend_from_slice(&tmp[..r]);
                }
            }
            BodyFraming::UntilClose => {
                body = std::mem::take(&mut self.pending);
                loop {
                    match self.s.read(&mut tmp) {
                        Ok(0) => break,
                        Ok(r) => body.extend_from_slice(&tmp[..r]),
                        Err(_) => return None,
                    }
                }
            }
        }
        Some(Response {
            status: h.status,
            head,
            body,
        })
    }

    /// True once the proxy has closed this connection.
    pub fn is_closed(&mut self) -> bool {
        let mut b = [0u8; 1];
        self.s
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        matches!(self.s.read(&mut b), Ok(0))
    }

    pub fn get(&mut self, path: &str) -> Option<Response> {
        self.send(format!("GET {path} HTTP/1.1\r\nHost: app.test\r\n\r\n").as_bytes());
        self.read(b"GET")
    }
}

/// Decode a chunked body (as forwarded verbatim) into its payload.
pub fn dechunk(raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut i = 0;
    if raw.is_empty() {
        return out; // a bodyless request on the same connection
    }
    loop {
        let line_end = i + raw[i..].windows(2).position(|w| w == b"\r\n").unwrap();
        let line = std::str::from_utf8(&raw[i..line_end]).unwrap();
        let size = usize::from_str_radix(line.split(';').next().unwrap().trim(), 16).unwrap();
        i = line_end + 2;
        if size == 0 {
            return out;
        }
        out.extend_from_slice(&raw[i..i + size]);
        i += size + 2;
    }
}

// ---------------------------------------------------------------------------
// TLS: certificates and client configuration.

use std::path::PathBuf;
use std::sync::OnceLock;

use rustls::pki_types::CertificateDer;
use rustls::{ClientConfig, RootCertStore, SupportedProtocolVersion};

pub struct TestCert {
    pub der: CertificateDer<'static>,
    pub cert: PathBuf,
    pub key: PathBuf,
}

/// A fresh self-signed certificate for `app.test`, written as PEM files.
pub fn make_cert() -> TestCert {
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

pub fn cert() -> &'static TestCert {
    static CERT: OnceLock<TestCert> = OnceLock::new();
    CERT.get_or_init(make_cert)
}

pub fn tls_config(origin: SocketAddr, c: &TestCert) -> String {
    format!(
        "{}\n[tls]\nlisten = \"127.0.0.1:0\"\ncert = {:?}\nkey = {:?}\n",
        config_to(origin),
        c.cert,
        c.key
    )
}

pub fn client_config(
    c: &TestCert,
    versions: &[&'static SupportedProtocolVersion],
    alpn: &[u8],
) -> Arc<ClientConfig> {
    let mut roots = RootCertStore::empty();
    roots.add(c.der.clone()).unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut config = ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(versions)
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![alpn.to_vec()];
    Arc::new(config)
}
