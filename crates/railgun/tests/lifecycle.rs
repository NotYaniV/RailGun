//! The built binary: startup line, hot reload over SIGHUP, graceful SIGTERM.

mod common;

use std::io::{BufRead, BufReader};
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::*;

struct Bin {
    child: Child,
    lines: Arc<Mutex<Vec<String>>>,
    cfg: PathBuf,
    addr: SocketAddr,
}

impl Drop for Bin {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_file(&self.cfg);
    }
}

fn free_addr() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

fn config(listen: SocketAddr, routes: &[(&str, SocketAddr)]) -> String {
    let mut s = format!(
        "[server]\nlisten = \"{listen}\"\nadmin = \"{}\"\n",
        free_addr()
    );
    for (i, (host, origin)) in routes.iter().enumerate() {
        s += &format!(
            "\n[[upstream]]\nname = \"u{i}\"\naddrs = [\"{origin}\"]\n\n[[route]]\nhost = \"{host}\"\nupstream = \"u{i}\"\n"
        );
    }
    s
}

static N: AtomicUsize = AtomicUsize::new(0);

fn start(routes: &[(&str, SocketAddr)], args: &[&str]) -> Bin {
    start_limited(routes, args, None)
}

/// `start` with the soft open-file limit lowered to `nofile` first, the way a
/// default container (soft 1024) or a service manager would leave it.
fn start_limited(routes: &[(&str, SocketAddr)], args: &[&str], nofile: Option<u32>) -> Bin {
    let addr = free_addr();
    let cfg = std::env::temp_dir().join(format!(
        "railgun-test-{}-{}.toml",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    std::fs::write(&cfg, config(addr, routes)).unwrap();
    let mut cmd = match nofile {
        None => Command::new(env!("CARGO_BIN_EXE_railgun")),
        Some(n) => {
            let mut c = Command::new("sh");
            c.args(["-c", &format!("ulimit -S -n {n} && exec \"$0\" \"$@\"")])
                .arg(env!("CARGO_BIN_EXE_railgun"));
            c
        }
    };
    let mut child = cmd
        .arg("--config")
        .arg(&cfg)
        .args(args)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let lines = Arc::new(Mutex::new(Vec::new()));
    let (l, err) = (lines.clone(), child.stderr.take().unwrap());
    std::thread::spawn(move || {
        for line in BufReader::new(err).lines().map_while(Result::ok) {
            l.lock().unwrap().push(line);
        }
    });
    let b = Bin {
        child,
        lines,
        cfg,
        addr,
    };
    b.wait_line("railgun ");
    b
}

impl Bin {
    fn wait_line(&self, needle: &str) -> String {
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if let Some(l) = self
                .lines
                .lock()
                .unwrap()
                .iter()
                .find(|l| l.contains(needle))
            {
                return l.clone();
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        panic!("no line with {needle:?}: {:?}", self.lines.lock().unwrap());
    }

    fn signal(&self, sig: &str) {
        let ok = Command::new("kill")
            .args(["-s", sig, &self.child.id().to_string()])
            .status()
            .unwrap()
            .success();
        assert!(ok, "kill -s {sig}");
    }

    fn reload(&self, routes: &[(&str, SocketAddr)]) {
        std::fs::write(&self.cfg, config(self.addr, routes)).unwrap();
        self.signal("HUP");
    }

    fn get_host(&self, host: &str) -> Option<Response> {
        let mut c = Client::connect(self.addr);
        c.send(format!("GET / HTTP/1.1\r\nHost: {host}\r\n\r\n").as_bytes());
        c.read(b"GET")
    }
}

/// Retry `f` until it holds or 5 s pass.
fn eventually(mut f: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if f() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    false
}

fn slow_origin(body: &'static [u8], delay: Duration) -> Origin {
    start_origin(move |_| {
        std::thread::sleep(delay);
        ok_response(body)
    })
}

#[test]
fn startup_line_reports_driver_and_workers() {
    let o = start_origin(|_| ok_response(b"x"));
    let b = start(
        &[("app.test", o.addr)],
        &["--workers", "2", "--sample-rate", "16"],
    );
    let line = b.wait_line("railgun ");
    assert!(line.contains(env!("CARGO_PKG_VERSION")), "{line}");
    assert!(line.contains("workers=2"), "{line}");
    assert!(line.contains("cpus=["), "{line}");
    assert!(
        ["driver=io_uring", "driver=epoll", "driver=kqueue"]
            .iter()
            .any(|d| line.contains(d)),
        "{line}"
    );
    assert!(line.contains("instrument=on sample_rate=16"), "{line}");
    assert_eq!(b.get_host("app.test").unwrap().status, 200);
}

#[test]
fn instrument_off_is_reported() {
    let o = start_origin(|_| ok_response(b"x"));
    let b = start(
        &[("app.test", o.addr)],
        &["--workers", "1", "--instrument=false"],
    );
    assert!(b.wait_line("railgun ").contains("instrument=off"));
}

#[test]
fn reload_swaps_routes_without_dropping_inflight() {
    let a = slow_origin(b"A", Duration::from_millis(800));
    let bo = start_origin(|_| ok_response(b"B"));
    let b = start(&[("app.test", a.addr)], &["--workers", "1"]);
    let addr = b.addr;
    let inflight = std::thread::spawn(move || {
        let mut c = Client::connect(addr);
        c.get("/").map(|r| r.body)
    });
    std::thread::sleep(Duration::from_millis(200));
    b.reload(&[("app.test", bo.addr)]);
    assert_eq!(inflight.join().unwrap().as_deref(), Some(&b"A"[..]));
    assert!(eventually(|| b
        .get_host("app.test")
        .is_some_and(|r| r.body == b"B")));
}

#[test]
fn reload_keeps_upstream_pool() {
    let o = start_origin(|_| ok_response(b"x"));
    let b = start(&[("app.test", o.addr)], &["--workers", "1"]);
    let mut c = Client::connect(b.addr);
    assert_eq!(c.get("/").unwrap().status, 200);
    assert_eq!(c.get("/").unwrap().status, 200);
    assert_eq!(o.accepted(), 1);
    // Same upstream, one more route: the reload is visible once other.test routes.
    b.reload(&[("app.test", o.addr), ("other.test", o.addr)]);
    assert!(eventually(|| b
        .get_host("other.test")
        .is_some_and(|r| r.status == 200)));
    assert_eq!(c.get("/").unwrap().status, 200);
    assert_eq!(
        o.accepted(),
        1,
        "reload dropped the pooled upstream connection"
    );
}

#[test]
fn invalid_reload_keeps_old_config() {
    let o = start_origin(|_| ok_response(b"x"));
    let b = start(&[("app.test", o.addr)], &["--workers", "1"]);
    std::fs::write(&b.cfg, "this is [not toml").unwrap();
    b.signal("HUP");
    b.wait_line("reload failed");
    assert_eq!(b.get_host("app.test").unwrap().status, 200);
}

#[test]
fn sigterm_drains_inflight_then_exits() {
    let o = slow_origin(b"slow", Duration::from_millis(800));
    let mut b = start(&[("app.test", o.addr)], &["--workers", "2"]);
    let addr = b.addr;
    let inflight = std::thread::spawn(move || {
        let mut c = Client::connect(addr);
        c.get("/").map(|r| r.body)
    });
    // An idle keepalive connection must not hold up the exit.
    let mut idle = Client::connect(b.addr);
    assert_eq!(idle.get("/").unwrap().status, 200);
    std::thread::sleep(Duration::from_millis(200));
    b.signal("TERM");
    assert_eq!(inflight.join().unwrap().as_deref(), Some(&b"slow"[..]));
    let started = Instant::now();
    let status = loop {
        if let Some(s) = b.child.try_wait().unwrap() {
            break s;
        }
        assert!(started.elapsed() < Duration::from_secs(10), "did not exit");
        std::thread::sleep(Duration::from_millis(20));
    };
    assert!(status.success(), "{status:?}");
    assert!(idle.is_closed());
}

#[cfg(target_os = "linux")]
#[test]
fn two_workers_idle_rss_under_32mb() {
    let o = start_origin(|_| ok_response(b"x"));
    let b = start(&[("app.test", o.addr)], &["--workers", "2"]);
    assert_eq!(b.get_host("app.test").unwrap().status, 200);
    std::thread::sleep(Duration::from_millis(200));
    let status = std::fs::read_to_string(format!("/proc/{}/status", b.child.id())).unwrap();
    let kb: u64 = status
        .lines()
        .find(|l| l.starts_with("VmRSS:"))
        .and_then(|l| l.split_whitespace().nth(1))
        .unwrap()
        .parse()
        .unwrap();
    assert!(kb < 32 * 1024, "idle RSS {kb} kB");
}

#[test]
fn low_soft_fd_limit_is_raised() {
    let o = start_origin(|_| ok_response(b"x"));
    let b = start_limited(&[("app.test", o.addr)], &["--workers", "1"], Some(64));
    // 120 concurrent clients need ~240 descriptors (client + upstream each).
    let mut clients: Vec<Client> = (0..120).map(|_| Client::connect(b.addr)).collect();
    for c in &mut clients {
        c.send(b"GET / HTTP/1.1\r\nHost: app.test\r\n\r\n");
    }
    for (i, c) in clients.iter_mut().enumerate() {
        assert_eq!(c.read(b"GET").map(|r| r.status), Some(200), "client {i}");
    }
}
