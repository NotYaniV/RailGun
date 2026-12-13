//! Moving message bodies between connections according to their framing.
//!
//! Buffers are owned and moved into every I/O call (compio's completion
//! model): `buf` holds bytes read from the source but not yet forwarded. On
//! success it holds exactly the bytes read past the end of the body — the next
//! pipelined message, or an origin's overrun.

use std::io;
use std::time::Duration;

use compio::BufResult;
use compio::buf::IntoInner;
use compio::io::{AsyncReadExt, AsyncWriteExt};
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
    let cap = buf.capacity();
    let b = std::mem::take(buf);
    match compio::time::timeout(t, s.write_all(b)).await {
        Ok(BufResult(res, mut b)) => {
            b.clear();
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

/// Relay one body of `framing` from `src` to `dst`.
pub async fn relay_body(
    src: &mut TcpStream,
    src_timeout: Duration,
    dst: &mut TcpStream,
    dst_timeout: Duration,
    framing: BodyFraming,
    buf: &mut Vec<u8>,
) -> Result<(), RelayError> {
    match framing {
        BodyFraming::None | BodyFraming::Length(0) => Ok(()),
        BodyFraming::Length(n) => {
            let mut remaining = n;
            loop {
                if buf.is_empty()
                    && read_more(src, buf, src_timeout)
                        .await
                        .map_err(RelayError::src)?
                        == 0
                {
                    return Err(RelayError::src(io::ErrorKind::UnexpectedEof.into()));
                }
                let k = (buf.len() as u64).min(remaining) as usize;
                write_prefix(dst, buf, k, dst_timeout)
                    .await
                    .map_err(RelayError::dst)?;
                remaining -= k as u64;
                if remaining == 0 {
                    return Ok(());
                }
            }
        }
        BodyFraming::Chunked => {
            let mut scanner = ChunkScanner::default();
            loop {
                if buf.is_empty()
                    && read_more(src, buf, src_timeout)
                        .await
                        .map_err(RelayError::src)?
                        == 0
                {
                    return Err(RelayError::src(io::ErrorKind::UnexpectedEof.into()));
                }
                let (used, done) = scanner.scan(buf).map_err(|e| {
                    RelayError::src(io::Error::new(io::ErrorKind::InvalidData, format!("{e:?}")))
                })?;
                write_prefix(dst, buf, used, dst_timeout)
                    .await
                    .map_err(RelayError::dst)?;
                if done {
                    return Ok(());
                }
            }
        }
        BodyFraming::UntilClose => loop {
            if buf.is_empty()
                && read_more(src, buf, src_timeout)
                    .await
                    .map_err(RelayError::src)?
                    == 0
            {
                return Ok(());
            }
            write_all(dst, buf, dst_timeout)
                .await
                .map_err(RelayError::dst)?;
        },
    }
}
