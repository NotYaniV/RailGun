//! The admin endpoint, on the control thread (blocking std::net, never on a
//! worker core): `GET /metrics`, `POST /reload`, `GET /healthz`.
//!
//! One connection at a time, `Connection: close`. It is meant for a scraper
//! and an operator on a loopback or private address, not for traffic.

use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use railgun_http::parse_request;

use crate::metrics::{CoreMetrics, render_prometheus};

const MAX_HEAD: usize = 8192;
const IO_TIMEOUT: Duration = Duration::from_secs(2);

/// Bind `addr` and serve the admin endpoint on a new thread. Returns the bound
/// address (for port 0) and the thread handle.
pub fn serve_admin(
    addr: SocketAddr,
    cores: Vec<Arc<CoreMetrics>>,
    reload: flume::Sender<()>,
) -> io::Result<(SocketAddr, JoinHandle<()>)> {
    let l = TcpListener::bind(addr)?;
    let bound = l.local_addr()?;
    let h = std::thread::Builder::new()
        .name("railgun-admin".into())
        .spawn(move || {
            for s in l.incoming().flatten() {
                let _ = handle(s, &cores, &reload);
            }
        })?;
    Ok((bound, h))
}

fn handle(
    mut s: TcpStream,
    cores: &[Arc<CoreMetrics>],
    reload: &flume::Sender<()>,
) -> io::Result<()> {
    s.set_read_timeout(Some(IO_TIMEOUT))?;
    s.set_write_timeout(Some(IO_TIMEOUT))?;
    let mut buf = vec![0u8; MAX_HEAD];
    let mut len = 0;
    let (status, ctype, body) = loop {
        match parse_request(&buf[..len]) {
            Ok(Some((_, req))) => {
                break route(req.method.get(&buf), req.target.get(&buf), cores, reload);
            }
            Ok(None) if len < buf.len() => {}
            _ => break (400, "text/plain", "bad request\n".to_string()),
        }
        let n = s.read(&mut buf[len..])?;
        if n == 0 {
            return Ok(());
        }
        len += n;
    };
    let reason = match status {
        200 => "OK",
        202 => "Accepted",
        400 => "Bad Request",
        404 => "Not Found",
        _ => "Method Not Allowed",
    };
    let head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    s.write_all(head.as_bytes())?;
    s.write_all(body.as_bytes())
}

fn route(
    method: &[u8],
    target: &[u8],
    cores: &[Arc<CoreMetrics>],
    reload: &flume::Sender<()>,
) -> (u16, &'static str, String) {
    let text = "text/plain";
    match (method, target) {
        (b"GET", b"/metrics") => {
            let mut out = String::with_capacity(4096);
            render_prometheus(cores, &mut out);
            (200, "text/plain; version=0.0.4", out)
        }
        (b"GET", b"/healthz") => (200, text, "ok\n".into()),
        (b"POST", b"/reload") => {
            // The control thread re-reads the config; the outcome is logged
            // there, so this only acknowledges the request.
            let _ = reload.send(());
            (202, text, "reload requested\n".into())
        }
        (_, b"/metrics" | b"/healthz" | b"/reload") => (405, text, "method not allowed\n".into()),
        _ => (404, text, "not found\n".into()),
    }
}
