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

use crate::timer::timeout;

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

pub(crate) fn timed_out() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "i/o timed out")
}

/// One side of an exchange, plain or TLS.
#[allow(async_fn_in_trait)] // single-threaded: no caller needs `Send` futures
pub trait Io {
    /// Read more bytes into the spare capacity of `buf` (the caller makes sure
    /// there is some). `Ok(0)` is EOF.
    async fn read_more(&mut self, buf: &mut Vec<u8>, t: Duration) -> io::Result<usize>;

    /// Write `buf[..k]` and remove it from `buf`.
    async fn write_prefix(&mut self, buf: &mut Vec<u8>, k: usize, t: Duration) -> io::Result<()>;

    /// Write all of `buf` as the last bytes, then end the stream; leaves `buf`
    /// empty.
    async fn write_last(&mut self, buf: &mut Vec<u8>, t: Duration) -> io::Result<()>;

    /// Write all of `buf`, leaving it empty (capacity kept).
    async fn write_buf(&mut self, buf: &mut Vec<u8>, t: Duration) -> io::Result<()> {
        self.write_prefix(buf, buf.len(), t).await
    }
}

impl Io for TcpStream {
    async fn read_more(&mut self, buf: &mut Vec<u8>, t: Duration) -> io::Result<usize> {
        read_more(self, buf, t).await
    }
    async fn write_prefix(&mut self, buf: &mut Vec<u8>, k: usize, t: Duration) -> io::Result<()> {
        write_prefix(self, buf, k, t).await
    }
    async fn write_last(&mut self, buf: &mut Vec<u8>, t: Duration) -> io::Result<()> {
        write_last(self, buf, t).await
    }
}

/// A connection read and written at the same time (one end of a tunnel).
#[allow(async_fn_in_trait)]
pub trait Duplex {
    /// Read into the empty `buf`; it comes back empty at EOF.
    async fn recv(&self, buf: Vec<u8>) -> io::Result<Vec<u8>>;
    /// Write all of `buf`.
    async fn send(&self, buf: Vec<u8>) -> io::Result<Vec<u8>>;
}

impl Duplex for TcpStream {
    async fn recv(&self, buf: Vec<u8>) -> io::Result<Vec<u8>> {
        let mut s = self;
        let BufResult(res, buf) = s.read(buf).await;
        res.map(|_| buf)
    }
    async fn send(&self, buf: Vec<u8>) -> io::Result<Vec<u8>> {
        let mut s = self;
        let BufResult(res, buf) = s.write_all(buf).await;
        res.map(|()| buf)
    }
}

/// Read more bytes from `s` into the spare capacity of `buf`. `Ok(0)` is EOF.
/// The caller guarantees spare capacity exists.
pub async fn read_more(s: &mut TcpStream, buf: &mut Vec<u8>, t: Duration) -> io::Result<usize> {
    debug_assert!(buf.len() < buf.capacity());
    let cap = buf.capacity();
    let b = std::mem::take(buf);
    match timeout(t, s.append(b)).await {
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
    match timeout(t, s.write_all(b)).await {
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

/// Write all of `buf` as the last bytes on `s`, then end the stream; leaves
/// `buf` empty.
///
/// The bytes are sent as "more to come", so the FIN that follows at once goes
/// out in the same segment as the end of the data, not in a packet of its own.
/// It is an explicit shutdown, not just a close: closing with unread input
/// resets the connection and would discard what is still held back.
pub async fn write_last(s: &mut TcpStream, buf: &mut Vec<u8>, t: Duration) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        let cap = buf.capacity();
        let b = std::mem::take(buf);
        match timeout(t, send_more(s, b)).await {
            Ok((res, b)) => {
                *buf = b;
                buf.clear();
                res?;
            }
            Err(_) => {
                *buf = Vec::with_capacity(cap);
                return Err(timed_out());
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    write_all(s, buf, t).await?;
    // Fails only if the peer is already gone; the write itself succeeded.
    let _ = rustix::net::shutdown(&*s, rustix::net::Shutdown::Write);
    Ok(())
}

/// `write_all` with `MSG_MORE`.
#[cfg(target_os = "linux")]
async fn send_more(s: &TcpStream, mut b: Vec<u8>) -> (io::Result<()>, Vec<u8>) {
    use compio::buf::IoBuf;
    use compio::driver::ToSharedFd;
    use compio::driver::op::{Send, SendFlags};

    let mut sent = 0;
    while sent < b.len() {
        let op = Send::new(
            s.to_shared_fd(),
            b.slice(sent..),
            SendFlags::NOSIGNAL | SendFlags::MORE,
        );
        let BufResult(res, op) = compio::runtime::submit(op).await;
        b = op.into_inner().into_inner();
        match res {
            Ok(0) => return (Err(io::ErrorKind::WriteZero.into()), b),
            Ok(n) => sent += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return (Err(e), b),
        }
    }
    (Ok(()), b)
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
    match timeout(t, s.write_all(compio::buf::IoBuf::slice(b, ..k))).await {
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
/// one write for a head and the body bytes read along with it. `last`: nothing
/// more will be written to `s` (see [`write_last`]).
async fn send(
    s: &mut impl Io,
    buf: &mut Vec<u8>,
    k: usize,
    head: &mut Vec<u8>,
    last: bool,
    t: Duration,
) -> io::Result<()> {
    if head.is_empty() {
        if last && k == buf.len() {
            return s.write_last(buf, t).await;
        }
        return s.write_prefix(buf, k, t).await;
    }
    head.extend_from_slice(&buf[..k]);
    buf.drain(..k);
    if last {
        s.write_last(head, t).await
    } else {
        s.write_buf(head, t).await
    }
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
///
/// `close`: `dst` takes nothing after this body, so end its stream with it.
#[allow(clippy::too_many_arguments)]
pub async fn relay_body<S: Io, D: Io>(
    src: &mut S,
    src_timeout: Duration,
    dst: &mut D,
    dst_timeout: Duration,
    framing: BodyFraming,
    chunks: Chunks,
    head: &mut Vec<u8>,
    buf: &mut Vec<u8>,
    close: bool,
) -> Result<u64, RelayError> {
    let no_body = matches!(framing, BodyFraming::None | BodyFraming::Length(0));
    if !head.is_empty() && no_body && close {
        dst.write_last(head, dst_timeout)
            .await
            .map_err(RelayError::dst)?;
    } else if !head.is_empty() && (buf.is_empty() || no_body) {
        dst.write_buf(head, dst_timeout)
            .await
            .map_err(RelayError::dst)?;
    }
    let fill = async |src: &mut S, buf: &mut Vec<u8>| -> Result<usize, RelayError> {
        if !buf.is_empty() {
            return Ok(buf.len());
        }
        src.read_more(buf, src_timeout)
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
                let last = close && k as u64 == remaining;
                send(dst, buf, k, head, last, dst_timeout)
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
                        send(dst, buf, used, head, close && done, dst_timeout)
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
                            send(dst, &mut decoded, k, head, close && done, dst_timeout)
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
                    // A clean end is the only sign that the body is complete:
                    // under TLS it must be told apart from a cut-off one.
                    if close {
                        dst.write_last(buf, dst_timeout)
                            .await
                            .map_err(RelayError::dst)?;
                    }
                    return Ok(sent);
                }
                sent += buf.len() as u64;
                let k = buf.len();
                send(dst, buf, k, head, false, dst_timeout)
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
    a: impl Duplex,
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
    src: &impl Duplex,
    dst: &impl Duplex,
    mut buf: Vec<u8>,
    cap: usize,
    last: &Cell<Instant>,
) {
    buf.reserve(cap.saturating_sub(buf.len()).max(1));
    loop {
        if !buf.is_empty() {
            match dst.send(buf).await {
                Ok(b) => buf = b,
                Err(_) => return,
            }
            buf.clear();
            last.set(Instant::now());
        }
        match src.recv(buf).await {
            Ok(b) if !b.is_empty() => {
                buf = b;
                last.set(Instant::now());
            }
            _ => return, // EOF or error
        }
    }
}
