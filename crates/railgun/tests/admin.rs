//! Metrics counters, latency sampling and the admin endpoint.

mod common;

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

use common::*;
use railgun::admin::serve_admin;

fn admin(addr: SocketAddr, req: &str) -> String {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.write_all(req.as_bytes()).unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).unwrap();
    out
}

fn scrape(p: &TestProxy) -> String {
    let (tx, _rx) = flume::unbounded();
    let (addr, _h) = serve_admin("127.0.0.1:0".parse().unwrap(), p.metrics.clone(), tx).unwrap();
    let r = admin(addr, "GET /metrics HTTP/1.1\r\nHost: admin\r\n\r\n");
    assert!(r.starts_with("HTTP/1.1 200"), "{r}");
    r
}

/// Sum of every sample of `name` (any labels).
fn total(body: &str, name: &str) -> u64 {
    body.lines()
        .filter(|l| !l.starts_with('#'))
        .filter(|l| l.split([' ', '{']).next() == Some(name))
        .map(|l| l.rsplit(' ').next().unwrap().parse::<u64>().unwrap())
        .sum()
}

fn run_gets(p: &TestProxy, n: usize) {
    let mut c = Client::connect(p.addr);
    for _ in 0..n {
        assert_eq!(c.get("/").unwrap().status, 200);
    }
}

#[test]
fn requests_reach_counters() {
    let o = start_origin(|_| ok_response(b"hi"));
    let p = start_proxy(&config_to(o.addr), 2);
    for _ in 0..4 {
        run_gets(&p, 25);
    }
    let m = scrape(&p);
    assert_eq!(total(&m, "railgun_requests_total"), 100, "{m}");
    assert_eq!(total(&m, "railgun_responses_total"), 100, "{m}");
    assert!(
        m.contains("railgun_responses_total{class=\"2xx\"} 100"),
        "{m}"
    );
    assert_eq!(total(&m, "railgun_accepts_total"), 4, "{m}");
    assert!(total(&m, "railgun_bytes_out_total") >= 100 * 2, "{m}");
    assert!(total(&m, "railgun_upstream_connects_total") >= 1, "{m}");
}

#[test]
fn sampling_rate_is_approximately_honoured() {
    let o = start_origin(|_| ok_response(b"hi"));
    let p = start_proxy_with(&config_to(o.addr), 1, 10);
    run_gets(&p, 1000);
    let m = scrape(&p);
    let samples = total(&m, "railgun_latency_seconds_count");
    assert!((70..=130).contains(&samples), "samples {samples}\n{m}");
    // Buckets are cumulative: +Inf equals the count.
    assert!(
        m.contains(&format!(
            "railgun_latency_seconds_bucket{{le=\"+Inf\"}} {samples}"
        )),
        "{m}"
    );
}

#[test]
fn instrument_off_records_no_latency() {
    let o = start_origin(|_| ok_response(b"hi"));
    let p = start_proxy_with(&config_to(o.addr), 1, 0);
    run_gets(&p, 50);
    let m = scrape(&p);
    assert_eq!(total(&m, "railgun_requests_total"), 50, "{m}");
    assert_eq!(total(&m, "railgun_latency_seconds_count"), 0, "{m}");
}

#[test]
fn per_core_label_present() {
    let o = start_origin(|_| ok_response(b"hi"));
    let p = start_proxy(&config_to(o.addr), 2);
    run_gets(&p, 3);
    let m = scrape(&p);
    assert!(m.contains("railgun_requests_total{core=\"0\"}"), "{m}");
    assert!(m.contains("railgun_requests_total{core=\"1\"}"), "{m}");
}

#[test]
fn admin_routes() {
    let p = start_proxy(NO_ROUTES, 1);
    let (tx, rx) = flume::unbounded();
    let (addr, _h) = serve_admin("127.0.0.1:0".parse().unwrap(), p.metrics.clone(), tx).unwrap();
    assert!(admin(addr, "GET /healthz HTTP/1.1\r\nHost: a\r\n\r\n").starts_with("HTTP/1.1 200"));
    assert!(admin(addr, "GET /nope HTTP/1.1\r\nHost: a\r\n\r\n").starts_with("HTTP/1.1 404"));
    assert!(admin(addr, "GET /reload HTTP/1.1\r\nHost: a\r\n\r\n").starts_with("HTTP/1.1 405"));
    assert!(rx.try_recv().is_err(), "GET must not reload");
    assert!(admin(addr, "POST /reload HTTP/1.1\r\nHost: a\r\n\r\n").starts_with("HTTP/1.1 202"));
    assert!(
        rx.recv_timeout(Duration::from_secs(1)).is_ok(),
        "POST /reload signalled nothing"
    );
    assert!(admin(addr, "garbage\r\n\r\n").starts_with("HTTP/1.1 400"));
}

#[test]
fn silent_admin_client_does_not_block_healthz() {
    let p = start_proxy(NO_ROUTES, 1);
    let (tx, _rx) = flume::unbounded();
    let (addr, _h) = serve_admin("127.0.0.1:0".parse().unwrap(), p.metrics.clone(), tx).unwrap();
    let _silent = TcpStream::connect(addr).unwrap(); // connects, never sends
    std::thread::sleep(Duration::from_millis(50));
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
    s.write_all(b"GET /healthz HTTP/1.1\r\nHost: a\r\n\r\n")
        .unwrap();
    let mut out = String::new();
    let _ = s.read_to_string(&mut out);
    assert!(out.starts_with("HTTP/1.1 200"), "healthz blocked: {out:?}");
}
