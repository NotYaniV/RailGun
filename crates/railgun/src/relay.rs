//! Moving message bodies between connections according to their framing.
//!
//! Buffers are owned and moved into every I/O call (compio's completion
//! model): `buf` holds bytes read from the source but not yet forwarded. On
//! success it holds exactly the bytes read past the end of the body — the next
//! pipelined message, or an origin's overrun.

use std::cell::Cell;
use std::io;
use std::pin::pin;
use std::time::{Duration, Instant};

use compio::BufResult;
use compio::buf::IntoInner;
use compio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use compio::net::TcpStream;
use railgun_http::{BodyFraming, ChunkScanner};

/// Which connection a relay failure belongs to, so a client's fault is not
/// blamed on the upstream (and vice versa).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Src,
    Dst,
}

#[derive(Debug)]
pub struct RelayError {
    pub side: Side,
    pub err: io::Error,
}

impl RelayError {
    fn src(err: io::Error) -> Self {
        Self {
            side: Side::Src,
            err,
        }
    }
    fn dst(err: io::Error) -> Self {
        Self {
            side: Side::Dst,
            err,
        }
    }
}

fn timed_out() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "i/o timed out")
}

/// Read more bytes from `s` into the spare capacity of `buf`. `Ok(0)` is EOF.
/// The caller guarantees spare capacity exists.
pub async fn read_more(s: &mut TcpStream, buf: &mut Vec<u8>, t: Duration) -> io::Result<usize> {
    debug_assert!(buf.len() < buf.capacity());
    let cap = buf.capacity();
    let b = std::mem::take(buf);
    match compio::time::timeout(t, s.append(b)).await {
        Ok(BufResult(res, b)) => {
            *buf = b;
            res
        }
        Err(_) => {
            // The cancelled read kept the buffer; leave a usable one behind.
            *buf = Vec::with_capacity(cap);
            Err(timed_out())
        }
    }
}

/// Write all of `buf` to `s`, leaving `buf` empty (capacity kept).
pub async fn write_all(s: &mut TcpStream, buf: &mut Vec<u8>, t: Duration) -> io::Result<()> {
    let r = write_keep(s, buf, t).await;
    buf.clear();
    r
}

/// Write all of `buf` to `s`; `buf` keeps its contents unless the write
/// timed out (so a request head can be replayed on a fresh connection).
pub async fn write_keep(s: &mut TcpStream, buf: &mut Vec<u8>, t: Duration) -> io::Result<()> {
    let cap = buf.capacity();
    let b = std::mem::take(buf);
    match compio::time::timeout(t, s.write_all(b)).await {
        Ok(BufResult(res, b)) => {
            *buf = b;
            res
        }
        Err(_) => {
            *buf = Vec::with_capacity(cap);
            Err(timed_out())
        }
    }
}

/// Write `buf[..k]` to `s` and remove it from `buf`.
async fn write_prefix(
    s: &mut TcpStream,
    buf: &mut Vec<u8>,
    k: usize,
    t: Duration,
) -> io::Result<()> {
    if k == buf.len() {
        return write_all(s, buf, t).await;
    }
    let cap = buf.capacity();
    let b = std::mem::take(buf);
    match compio::time::timeout(t, s.write_all(compio::buf::IoBuf::slice(b, ..k))).await {
        Ok(BufResult(res, slice)) => {
            let mut b = slice.into_inner();
            b.drain(..k);
            *buf = b;
            res
        }
        Err(_) => {
            *buf = Vec::with_capacity(cap);
            Err(timed_out())
        }
    }
}

/// Write `buf[..k]` (removing it from `buf`), preceded by `head` if any:
/// one write for a head and the body bytes read along with it.
async fn send(
    s: &mut TcpStream,
    buf: &mut Vec<u8>,
    k: usize,
    head: &mut Vec<u8>,
    t: Duration,
) -> io::Result<()> {
    if head.is_empty() {
        return write_prefix(s, buf, k, t).await;
    }
    head.extend_from_slice(&buf[..k]);
    buf.drain(..k);
    write_all(s, head, t).await
}

/// How a chunked body is passed on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Chunks {
    /// Framing and all, as received.
    Keep,
    /// Payload only (for an HTTP/1.0 client; the caller ends it by closing).
    Decode,
}

/// Relay one body of `framing` from `src` to `dst`; returns the body bytes
/// written to `dst` (chunk framing included unless decoding).
///
/// `head` (a message head not yet written, or empty) goes out with the first
/// body bytes in one write; if no body bytes are buffered yet it is written
/// first on its own, so the head is never held back waiting on the body.
#[allow(clippy::too_many_arguments)]
pub async fn relay_body(
    src: &mut TcpStream,
    src_timeout: Duration,
    dst: &mut TcpStream,
    dst_timeout: Duration,
    framing: BodyFraming,
    chunks: Chunks,
    head: &mut Vec<u8>,
    buf: &mut Vec<u8>,
) -> Result<u64, RelayError> {
    let no_body = matches!(framing, BodyFraming::None | BodyFraming::Length(0));
    if !head.is_empty() && (buf.is_empty() || no_body) {
        write_all(dst, head, dst_timeout)
            .await
            .map_err(RelayError::dst)?;
    }
    let fill = async |src: &mut TcpStream, buf: &mut Vec<u8>| -> Result<usize, RelayError> {
        if !buf.is_empty() {
            return Ok(buf.len());
        }
        read_more(src, buf, src_timeout)
            .await
            .map_err(RelayError::src)
    };
    match framing {
        BodyFraming::None | BodyFraming::Length(0) => Ok(0),
        BodyFraming::Length(n) => {
            let mut remaining = n;
            loop {
                if fill(src, buf).await? == 0 {
                    return Err(RelayError::src(io::ErrorKind::UnexpectedEof.into()));
                }
                let k = (buf.len() as u64).min(remaining) as usize;
                send(dst, buf, k, head, dst_timeout)
                    .await
                    .map_err(RelayError::dst)?;
                remaining -= k as u64;
                if remaining == 0 {
                    return Ok(n);
                }
            }
        }
        BodyFraming::Chunked => {
            let mut scanner = ChunkScanner::default();
            let mut decoded = Vec::new();
            let mut sent = 0u64;
            loop {
                if fill(src, buf).await? == 0 {
                    return Err(RelayError::src(io::ErrorKind::UnexpectedEof.into()));
                }
                let bad = |e| {
                    RelayError::src(io::Error::new(io::ErrorKind::InvalidData, format!("{e:?}")))
                };
                let done = match chunks {
                    Chunks::Keep => {
                        let (used, done) = scanner.scan(buf).map_err(bad)?;
                        send(dst, buf, used, head, dst_timeout)
                            .await
                            .map_err(RelayError::dst)?;
                        sent += used as u64;
                        done
                    }
                    Chunks::Decode => {
                        let (used, done) = scanner.decode(buf, &mut decoded).map_err(bad)?;
                        buf.drain(..used);
                        sent += decoded.len() as u64;
                        if !decoded.is_empty() || (done && !head.is_empty()) {
                            let k = decoded.len();
                            send(dst, &mut decoded, k, head, dst_timeout)
                                .await
                                .map_err(RelayError::dst)?;
                        }
                        done
                    }
                };
                if done {
                    return Ok(sent);
                }
            }
        }
        BodyFraming::UntilClose => {
            let mut sent = 0u64;
            loop {
                if fill(src, buf).await? == 0 {
                    return Ok(sent);
                }
                sent += buf.len() as u64;
                let k = buf.len();
                send(dst, buf, k, head, dst_timeout)
                    .await
                    .map_err(RelayError::dst)?;
            }
        }
    }
}

/// Copy bytes both ways between `a` and `b` (an upgraded connection) until
/// either side closes or errors, then close both. `a_prefix` is written to `a`
/// first and `b_prefix` to `b`: bytes already read past the 101 / the upgrade
/// request. The tunnel ends once neither direction has moved for `idle`.
///
/// The idle limit is one watchdog, not a timeout on each read: cancelling an
/// in-flight read is not reliable under io_uring (a completion that already
/// landed is discarded), so a per-read timeout could silently drop bytes.
/// Reads are only cancelled when the whole tunnel ends.
pub async fn tunnel(
    a: TcpStream,
    b: TcpStream,
    a_prefix: Vec<u8>,
    b_prefix: Vec<u8>,
    idle: Duration,
    cap: usize,
) {
    let last = Cell::new(Instant::now());
    let to_a = pin!(pump(&b, &a, a_prefix, cap, &last));
    let to_b = pin!(pump(&a, &b, b_prefix, cap, &last));
    // Whichever direction ends first ends the tunnel; dropping the other
    // cancels its in-flight I/O, and both sockets close on return.
    let pumps = futures_util::future::select(to_a, to_b);
    let watchdog = pin!(async {
        loop {
            let left = (last.get() + idle).saturating_duration_since(Instant::now());
            if left.is_zero() {
                return;
            }
            compio::time::sleep(left).await;
        }
    });
    futures_util::future::select(pumps, watchdog).await;
}

async fn pump(
    mut src: &TcpStream,
    mut dst: &TcpStream,
    mut buf: Vec<u8>,
    cap: usize,
    last: &Cell<Instant>,
) {
    buf.reserve(cap.saturating_sub(buf.len()).max(1));
    loop {
        if !buf.is_empty() {
            match dst.write_all(buf).await {
                BufResult(Ok(()), b) => buf = b,
                _ => return,
            }
            buf.clear();
            last.set(Instant::now());
        }
        match src.read(buf).await {
            BufResult(Ok(n), b) if n > 0 => {
                buf = b;
                last.set(Instant::now());
            }
            _ => return, // EOF or error
        }
    }
}
