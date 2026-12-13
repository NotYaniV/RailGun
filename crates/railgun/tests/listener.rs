mod common;

use std::io::Read;
use std::net::TcpStream;
use std::sync::atomic::Ordering;
use std::time::Duration;

use railgun::listener::bind_reuseport;

#[test]
fn reuseport_group_binds_same_port() {
    let first = bind_reuseport("127.0.0.1:0".parse().unwrap(), 128).unwrap();
    let addr = first.local_addr().unwrap();
    let rest: Vec<_> = (0..3).map(|_| bind_reuseport(addr, 128).unwrap()).collect();
    for l in &rest {
        assert_eq!(l.local_addr().unwrap(), addr);
    }
}

#[test]
fn worker_accepts_and_answers() {
    let p = common::start_proxy(common::NO_ROUTES, 1);
    let mut c = TcpStream::connect(p.addr).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    use std::io::Write;
    c.write_all(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
    let mut out = Vec::new();
    let _ = c.read_to_end(&mut out);
    assert!(
        out.starts_with(b"HTTP/1.1 "),
        "{:?}",
        String::from_utf8_lossy(&out)
    );
    assert_eq!(p.metrics[0].accepts.load(Ordering::Relaxed), 1);
}

// Port of railgun-go TestServeAcceptsOnEveryListenerInTheGroup: the kernel
// only load-balances a SO_REUSEPORT group on Linux, and a group that silently
// collapses to one reader shows up as tail latency, not as a failure.
#[cfg(target_os = "linux")]
#[test]
fn every_listener_in_group_accepts() {
    let p = common::start_proxy(common::NO_ROUTES, 4);
    let conns: Vec<_> = (0..200)
        .map(|_| TcpStream::connect(p.addr).unwrap())
        .collect();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let total: u64 = p
            .metrics
            .iter()
            .map(|m| m.accepts.load(Ordering::Relaxed))
            .sum();
        if total >= 200 || std::time::Instant::now() > deadline {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    for (i, m) in p.metrics.iter().enumerate() {
        assert!(
            m.accepts.load(Ordering::Relaxed) > 0,
            "worker {i} accepted nothing"
        );
    }
    drop(conns);
}

#[test]
fn driver_is_reported() {
    let name = railgun::worker::driver_name();
    assert!(
        name == "io_uring" || name == "epoll" || name == "kqueue",
        "{name}"
    );
}
