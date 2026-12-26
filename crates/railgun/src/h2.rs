//! The downstream HTTP/2 connection.
//!
//! The `h2` crate does framing, HPACK and flow control, but expects a
//! poll-based socket. It is given one end of an in-memory pipe instead: it
//! reads plaintext that rustls has decrypted and writes into a buffer that is
//! encrypted once `h2` has nothing more to say. One task per connection drives
//! everything: the streams, `h2`, one socket read and one socket write. So
//! whatever the streams produce in one turn leaves in one write, no I/O is
//! boxed, and dropping the task cancels every stream.
//!
//! Each stream is proxied as one HTTP/1.1 exchange over this core's pool.
//!
//! What a hostile client is held to:
//! - streams at once, header list size, window sizes: the constants below and
//!   `limits.read_buffer`;
//! - CONTINUATION and HPACK floods, resets of streams not yet accepted, tiny
//!   DATA frames: `h2`'s own limits;
//! - resets of accepted streams (each cost an upstream request): [`MAX_RESETS`];
//! - a window that never opens, a socket that never drains: `timeouts.write`;
//! - a connection without streams, PINGs or not: `timeouts.idle`.

use std::cell::{Cell, RefCell};
use std::future::{Future, pending, poll_fn};
use std::io::{self, IoSlice};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::future::{Fuse, FusedFuture, FutureExt};
use futures_util::stream::{FuturesUnordered, StreamExt};
use h2::server::{Connection, SendResponse};
use h2::{Reason, RecvStream, SendStream};
use http::header::{CONTENT_LENGTH, COOKIE, EXPECT, HOST, HeaderName, HeaderValue};
use http::{Method, Request, Response, StatusCode, request};
use railgun_http::{
    BodyFraming, ChunkScanner, MAX_HEADERS, ResponseHead, is_hop_by_hop, parse_response, strip_port,
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::config::{Snapshot, Timeouts};
use crate::conn::{CoreCtx, Head, give_buf, read_head, take_buf};
use crate::metrics::bump;
use crate::pool::Upstream;
use crate::relay::{Io, timed_out, write_keep};
use crate::timer::timeout;
use crate::tls::TlsStream;

/// Streams a client may have open at once (NGINX's default).
const MAX_STREAMS: u32 = 128;
/// Request body bytes accepted ahead of the origin, per stream and in total.
const STREAM_WINDOW: u32 = 256 << 10;
const CONNECTION_WINDOW: u32 = 1 << 20;
/// Response bytes queued in `h2` per stream. Queueing more only sends the
/// data through colder caches: 128 KiB was slower on 1 MiB responses.
const SEND_BUFFER: usize = 64 << 10;
/// Streams a client may cancel beyond those it lets finish. Cancelling is
/// normal, but opening streams only to reset them is an attack (CVE-2023-44487).
const MAX_RESETS: u32 = 2 * MAX_STREAMS;
/// How long a draining connection without streams may take to say goodbye.
const DRAIN_GRACE: Duration = Duration::from_secs(1);

/// Plaintext in one full TLS record.
const RECORD: usize = 16 << 10;
/// Encrypted bytes that may wait for the socket before `h2` is held back.
const MAX_BACKLOG: usize = 64 << 10;
/// Payloads up to this size are copied so the read buffer can be reused;
/// larger ones give their buffer away.
const COPY_MAX: usize = 8 << 10;

/// The pipe between `h2` and the TLS connection. Nothing here wakes anyone:
/// the task that polls `h2` also does the I/O, and polls it again after.
struct Pipe {
    tls: TlsStream,
    plain: RefCell<Vec<u8>>,
    /// Bytes encrypted since the last flush began.
    backlog: Cell<usize>,
    /// `h2` was refused a write since the last flush began.
    blocked: Cell<bool>,
    /// `h2` has read everything there is.
    starved: Cell<bool>,
}

impl Pipe {
    /// Take what `h2` writes: full records are encrypted straight from
    /// `bufs`, and only the rest is copied to wait for more.
    fn write(&self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        let mut plain = self.plain.borrow_mut();
        let n: usize = bufs.iter().map(|b| b.len()).sum();
        let total = plain.len() + n;
        let mut full = total - total % RECORD;
        if full == 0 {
            bufs.iter().for_each(|b| plain.extend_from_slice(b));
            return Ok(n);
        }
        self.backlog.set(self.backlog.get() + full);
        // `plain` is shorter than a record, so all of it goes.
        full -= plain.len();
        let mut parts = Vec::with_capacity(bufs.len() + 1);
        parts.push(IoSlice::new(&plain));
        let mut rest = Vec::new();
        for b in bufs {
            let (now, later) = b.split_at(full.min(b.len()));
            full -= now.len();
            parts.push(IoSlice::new(now));
            rest.push(later);
        }
        self.tls.write_plain_vectored(&parts)?;
        drop(parts);
        plain.clear();
        rest.iter().for_each(|b| plain.extend_from_slice(b));
        Ok(n)
    }

    /// Encrypt what is still waiting.
    fn seal(&self) -> io::Result<()> {
        let mut plain = self.plain.borrow_mut();
        if !plain.is_empty() {
            self.tls.write_plain(&plain)?;
            self.backlog.set(self.backlog.get() + plain.len());
            plain.clear();
        }
        Ok(())
    }

    async fn flush(&self, limit: Duration) -> io::Result<()> {
        self.backlog.set(0);
        timeout(limit, self.tls.flush())
            .await
            .unwrap_or_else(|_| Err(timed_out()))
    }
}

/// `h2`'s end of the [`Pipe`].
struct End(Rc<Pipe>);

impl AsyncRead for End {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let room = buf.remaining();
        match self.0.tls.read_plain(room, |plain| buf.put_slice(plain)) {
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                self.0.starved.set(true);
                Poll::Pending
            }
            r => Poll::Ready(r.map(|_| ())),
        }
    }
}

impl AsyncWrite for End {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.poll_write_vectored(cx, &[IoSlice::new(buf)])
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let p = &*self.0;
        if p.backlog.get() >= MAX_BACKLOG {
            p.blocked.set(true);
            return Poll::Pending;
        }
        Poll::Ready(p.write(bufs))
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// Notes that `h2` wants to be polled again. Streams wake it from within the
/// connection's own task, which polls it next anyway: no reschedule needed.
struct Flag(AtomicBool);

impl Wake for Flag {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Serve one HTTP/2 connection until it closes or must be closed.
pub async fn serve(tls: TlsStream, ctx: &Rc<CoreCtx>) {
    let snap = ctx.snapshot();
    let pipe = Rc::new(Pipe {
        tls,
        plain: RefCell::default(),
        backlog: Cell::new(0),
        blocked: Cell::new(false),
        starved: Cell::new(false),
    });
    let ended = drive(&pipe, ctx, &snap).await;
    if ended.is_ok()
        && let Some(mut pipe) = Rc::into_inner(pipe)
    {
        let _ = pipe
            .tls
            .write_last(&mut Vec::new(), snap.timeouts.write)
            .await;
    }
}

/// `Ok`: ended by the protocol, everything is flushed. `Err`: the socket
/// failed.
async fn drive(pipe: &Rc<Pipe>, ctx: &Rc<CoreCtx>, snap: &Snapshot) -> io::Result<()> {
    let t = &snap.timeouts;
    let mut handshake = h2::server::Builder::new()
        .max_concurrent_streams(MAX_STREAMS)
        .initial_window_size(STREAM_WINDOW)
        .initial_connection_window_size(CONNECTION_WINDOW)
        .max_header_list_size(snap.limits.read_buffer.min(u32::MAX as usize) as u32)
        .max_send_buffer_size(SEND_BUFFER)
        .handshake::<_, Bytes>(End(pipe.clone()));
    let mut h2: Option<Connection<End, Bytes>> = None;
    let mut streams = FuturesUnordered::new();
    let mut resets = 0u32;

    let flag = Arc::new(Flag(AtomicBool::new(false)));
    let h2_waker = Waker::from(flag.clone());
    let mut reading = pin!(Fuse::terminated());
    let mut writing = pin!(Fuse::terminated());
    // Runs while there are no streams; the first one is due like a first head.
    let mut idle = pin!(timeout(t.head, pending::<()>()).fuse());
    let mut drain = pin!(ctx.drain.wait().fuse());
    let mut draining = false;
    let mut closed = false;

    poll_fn(|cx| {
        loop {
            let mut again = false;

            while let Poll::Ready(Some(end)) = streams.poll_next_unpin(cx) {
                resets = match end {
                    Ended::Served => resets.saturating_sub(1),
                    Ended::Cancelled => resets + 1,
                };
                if resets > MAX_RESETS
                    && let Some(h2) = &mut h2
                {
                    h2.abrupt_shutdown(Reason::ENHANCE_YOUR_CALM);
                }
            }

            flag.0.store(false, Ordering::Relaxed);
            let h2_cx = &mut Context::from_waker(&h2_waker);
            match &mut h2 {
                _ if closed => {}
                None => match Pin::new(&mut handshake).poll(h2_cx) {
                    Poll::Ready(Ok(conn)) => {
                        h2 = Some(conn);
                        again = true;
                    }
                    Poll::Ready(Err(_)) => closed = true,
                    Poll::Pending => {}
                },
                Some(conn) => {
                    if !draining && drain.as_mut().poll(cx).is_ready() {
                        draining = true;
                        conn.graceful_shutdown();
                        if !idle.is_terminated() {
                            idle.set(timeout(DRAIN_GRACE, pending()).fuse());
                        }
                    }
                    loop {
                        match conn.poll_accept(h2_cx) {
                            Poll::Ready(Some(Ok((req, respond)))) => {
                                streams.push(stream(ctx.clone(), req, respond));
                                again = true;
                            }
                            Poll::Ready(_) => {
                                closed = true;
                                break;
                            }
                            Poll::Pending => break,
                        }
                    }
                }
            }
            if closed {
                streams.clear();
            }
            again |= flag.0.load(Ordering::Relaxed);

            if !streams.is_empty() {
                if !idle.is_terminated() {
                    idle.set(Fuse::terminated());
                }
            } else if !closed {
                if idle.is_terminated() {
                    let limit = if draining { DRAIN_GRACE } else { t.idle };
                    idle.set(timeout(limit, pending()).fuse());
                }
                if idle.as_mut().poll(cx).is_ready() {
                    match &mut h2 {
                        Some(conn) => conn.abrupt_shutdown(Reason::NO_ERROR),
                        None => closed = true,
                    }
                    again = true;
                }
            }

            pipe.seal()?;
            if writing.is_terminated() && pipe.tls.wants_write() {
                writing.set(pipe.flush(t.write).fuse());
            }
            if let Poll::Ready(r) = writing.as_mut().poll(cx) {
                r?;
                again |= pipe.tls.wants_write();
            }
            // A flush began since `h2` was refused: there is room again.
            if pipe.blocked.get() && pipe.backlog.get() < MAX_BACKLOG {
                pipe.blocked.set(false);
                again = true;
            }
            if closed && writing.is_terminated() && !pipe.tls.wants_write() {
                return Poll::Ready(Ok(()));
            }

            // Only once `h2` has taken everything: this is the backpressure.
            if !closed && pipe.starved.get() && reading.is_terminated() {
                reading.set(pipe.tls.receive().fuse());
            }
            if let Poll::Ready(r) = reading.as_mut().poll(cx) {
                r?;
                pipe.starved.set(false);
                again = true;
            }

            if !again {
                return Poll::Pending;
            }
        }
    })
    .await
}

/// How a stream ended.
enum Ended {
    Served,
    /// The client gave up on it.
    Cancelled,
}

enum Fail {
    /// Not proxied: answer with this status.
    Reject(u16),
    /// The upstream failed before the response started: answer with this.
    Upstream(u16),
    /// A stale pooled connection, for a request that is safe to replay.
    Retry,
    /// The response had started: cut the stream off.
    Reset(Reason),
    /// The client reset the stream, or the connection is gone.
    Cancelled,
}

async fn stream(
    ctx: Rc<CoreCtx>,
    req: Request<RecvStream>,
    mut respond: SendResponse<Bytes>,
) -> Ended {
    let m = &*ctx.metrics;
    let start = m.request().then(Instant::now);
    let result = proxy(&ctx, req, &mut respond).await;
    if let Some(start) = start {
        m.latency(start.elapsed());
    }
    let status = match result {
        Ok(()) => return Ended::Served,
        Err(Fail::Cancelled) => return Ended::Cancelled,
        Err(Fail::Reset(reason)) => {
            respond.send_reset(reason);
            return Ended::Served;
        }
        Err(Fail::Reject(s)) => s,
        Err(Fail::Upstream(s)) => {
            bump(&m.upstream_errors, 1);
            s
        }
        Err(Fail::Retry) => 502,
    };
    m.response(status);
    let mut resp = Response::new(());
    *resp.status_mut() = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY);
    resp.headers_mut()
        .insert(CONTENT_LENGTH, HeaderValue::from_static("0"));
    let _ = respond.send_response(resp, true);
    Ended::Served
}

/// Run `fut` unless the client resets the stream first.
async fn unless_reset<T>(
    mut reset: impl FnMut(&mut Context<'_>) -> bool,
    fut: impl Future<Output = T>,
) -> Result<T, Fail> {
    let mut fut = pin!(fut);
    poll_fn(|cx| match fut.as_mut().poll(cx) {
        Poll::Ready(v) => Poll::Ready(Ok(v)),
        Poll::Pending if reset(cx) => Poll::Ready(Err(Fail::Cancelled)),
        Poll::Pending => Poll::Pending,
    })
    .await
}

async fn proxy(
    ctx: &Rc<CoreCtx>,
    req: Request<RecvStream>,
    respond: &mut SendResponse<Bytes>,
) -> Result<(), Fail> {
    let m = &*ctx.metrics;
    let snap = ctx.snapshot();
    let t = &snap.timeouts;
    let (req, body) = req.into_parts();
    if req.method == Method::CONNECT {
        return Err(Fail::Reject(405));
    }
    let host = host(&req)?;
    let route = snap.route(strip_port(host)).ok_or(Fail::Reject(502))?;

    let mut body = Body::new(body, &req)?;
    let has_body = !body.done;
    let cap = snap.limits.copy_buffer.max(snap.limits.upstream_buffer);
    let mut out = take_buf(cap);
    append_request_head(&mut out, &req, host, &body)?;
    bump(&m.bytes_in, out.len() as u64);

    if has_body {
        // Answered here, like NGINX does, instead of asking the origin.
        if req.headers.contains_key(EXPECT) {
            let mut resp = Response::new(());
            *resp.status_mut() = StatusCode::CONTINUE;
            let _ = respond.send_informational(resp);
        }
        // As for HTTP/1.1: a small body is read in full before an upstream
        // connection is taken, so a trickling client cannot hold one.
        if body
            .left
            .is_some_and(|n| n <= snap.limits.read_buffer as u64)
        {
            let whole = async {
                while !body.done {
                    body.more(&mut out).await?;
                }
                Ok(())
            };
            timeout(t.head, whole)
                .await
                .unwrap_or(Err(Fail::Reject(408)))?;
        }
    }

    let mut up = unless_reset(
        |cx| respond.poll_reset(cx).is_ready(),
        ctx.pool.acquire(route, &snap.upstream(route).addrs),
    )
    .await?
    .map_err(|_| Fail::Upstream(502))?;
    if !up.reused {
        bump(&m.upstream_connects, 1);
    }
    let mut ubuf = take_buf(cap);
    let retryable = !has_body && req.method.is_idempotent();
    let (mut n, mut head) = loop {
        let first = unless_reset(
            |cx| respond.poll_reset(cx).is_ready(),
            request(&mut up, &mut out, &mut body, &mut ubuf, &snap, retryable),
        )
        .await?;
        match first {
            // `out` still holds the head. Never twice: the new connection is
            // not a reused one.
            Err(Fail::Retry) => {
                ubuf.clear();
                up = unless_reset(
                    |cx| respond.poll_reset(cx).is_ready(),
                    ctx.pool.connect(up.member()),
                )
                .await?
                .map_err(|_| Fail::Upstream(502))?;
                bump(&m.upstream_connects, 1);
            }
            r => break r?,
        }
    };
    give_buf(out);
    bump(&m.bytes_in, body.received);

    while head.informational() {
        // No upgrade was asked for: HTTP/2 has none.
        if head.status == 101 {
            return Err(Fail::Upstream(502));
        }
        // The client was already told to continue.
        if head.status != 100 {
            let _ = respond.send_informational(response_head(&ubuf[..n], &head)?);
        }
        ubuf.drain(..n);
        (n, head) = unless_reset(
            |cx| respond.poll_reset(cx).is_ready(),
            response(&mut up, &mut ubuf, &snap, false),
        )
        .await??;
    }

    let framing = head.framing(req.method.as_str().as_bytes());
    let resp = response_head(&ubuf[..n], &head)?;
    let mut down = respond
        .send_response(resp, framing == BodyFraming::None)
        .map_err(|_| Fail::Cancelled)?;
    m.response(head.status);
    bump(&m.bytes_out, n as u64);

    let mut src = Source {
        up,
        buf: ubuf,
        pos: n,
    };
    if framing != BodyFraming::None {
        let sent = relay(&mut src, &mut down, framing, cap, t).await?;
        bump(&m.bytes_out, sent);
    }
    // Bytes past the response belong to nobody: such an origin is out of sync.
    if head.keep_alive && framing != BodyFraming::UntilClose && src.pos == src.buf.len() {
        ctx.pool.release(src.up);
    }
    if src.buf.capacity() > 0 {
        give_buf(src.buf);
    }
    Ok(())
}

/// The host to route on and pass to the origin: `:authority`, else `Host`.
/// Both must agree (RFC 9113 8.3.1), or the origin might see another vhost.
fn host(req: &request::Parts) -> Result<&[u8], Fail> {
    let mut hosts = req.headers.get_all(HOST).iter().map(HeaderValue::as_bytes);
    let header = hosts.next();
    let authority = req.uri.authority().map(|a| a.as_str().as_bytes());
    let host = match (authority, header) {
        (Some(a), Some(h)) if !a.eq_ignore_ascii_case(h) => return Err(Fail::Reject(400)),
        (Some(a), _) => a,
        (None, Some(h)) => h,
        (None, None) => return Err(Fail::Reject(400)),
    };
    if hosts.next().is_some() || host.is_empty() || host.contains(&b'@') {
        return Err(Fail::Reject(400));
    }
    Ok(host)
}

/// Serialise the request for the HTTP/1.1 upstream hop.
///
/// `h2` and `http` have checked that names are lowercase tokens and values
/// hold no control bytes, and `h2` refuses connection-specific fields. The
/// path is checked here: `http` is laxer than an HTTP/1.1 request line.
fn append_request_head(
    out: &mut Vec<u8>,
    req: &request::Parts,
    host: &[u8],
    body: &Body,
) -> Result<(), Fail> {
    let path = req.uri.path_and_query().map_or("", |p| p.as_str());
    let origin_form = path.starts_with('/') || (path == "*" && req.method == Method::OPTIONS);
    if !origin_form || path.bytes().any(|c| c <= b' ' || c == 0x7f) {
        return Err(Fail::Reject(400));
    }
    let mut field = |parts: &[&[u8]]| parts.iter().for_each(|p| out.extend_from_slice(p));
    field(&[req.method.as_str().as_bytes(), b" ", path.as_bytes()]);
    field(&[b" HTTP/1.1\r\nHost: ", host, b"\r\n"]);
    let mut count = 1;
    for (name, value) in &req.headers {
        let n = name.as_str().as_bytes();
        if [HOST, CONTENT_LENGTH, EXPECT, COOKIE].contains(name) || is_hop_by_hop(n) {
            continue;
        }
        count += 1;
        field(&[n, b": ", value.as_bytes(), b"\r\n"]);
    }
    // Clients split cookies for compression; HTTP/1.1 takes one field
    // (RFC 9113 8.2.3).
    let mut sep: &[u8] = b"cookie: ";
    for value in req.headers.get_all(COOKIE) {
        field(&[sep, value.as_bytes()]);
        sep = b"; ";
    }
    if sep == b"; " {
        count += 1;
        field(&[b"\r\n"]);
    }
    if count > MAX_HEADERS {
        return Err(Fail::Reject(431));
    }
    match body.length {
        Some(n) => field(&[b"Content-Length: ", n.to_string().as_bytes(), b"\r\n"]),
        None if !body.done => field(&[b"Transfer-Encoding: chunked\r\n"]),
        None => {}
    }
    field(&[b"Connection: keep-alive\r\n\r\n"]);
    Ok(())
}

/// A request body being reframed for HTTP/1.1.
struct Body {
    stream: RecvStream,
    /// The declared length; `None` is sent chunked.
    length: Option<u64>,
    /// Bytes of `length` still to come.
    left: Option<u64>,
    received: u64,
    done: bool,
}

impl Body {
    fn new(stream: RecvStream, req: &request::Parts) -> Result<Body, Fail> {
        let length = match req.headers.get(CONTENT_LENGTH) {
            Some(v) => Some(
                v.to_str()
                    .ok()
                    .and_then(|v| v.parse().ok())
                    .ok_or(Fail::Reject(400))?,
            ),
            None => None,
        };
        let done = stream.is_end_stream() || length == Some(0);
        if done && length.is_some_and(|n| n > 0) {
            return Err(Fail::Reject(400));
        }
        Ok(Body {
            stream,
            length,
            left: length,
            received: 0,
            done,
        })
    }

    /// Wait for the next DATA and append it, with whatever else has arrived
    /// (up to about the capacity of `out`), framed for the upstream.
    async fn more(&mut self, out: &mut Vec<u8>) -> Result<(), Fail> {
        let mut next = self.stream.data().await;
        loop {
            if let Some(data) = next {
                let data = data.map_err(|_| Fail::Cancelled)?;
                let n = data.len();
                self.received += n as u64;
                let _ = self.stream.flow_control().release_capacity(n);
                if let Some(left) = &mut self.left {
                    // `h2` enforces the length too. Checked again because a
                    // body that disagrees with it is request smuggling.
                    *left = left.checked_sub(n as u64).ok_or(Fail::Cancelled)?;
                    out.extend_from_slice(&data);
                } else if n > 0 {
                    out.extend_from_slice(format!("{n:x}\r\n").as_bytes());
                    out.extend_from_slice(&data);
                    out.extend_from_slice(b"\r\n");
                }
                self.done = self.stream.is_end_stream();
            } else {
                self.done = true;
            }
            if self.done {
                return match self.left {
                    Some(0) => Ok(()),
                    Some(_) => Err(Fail::Cancelled),
                    None => {
                        out.extend_from_slice(b"0\r\n\r\n");
                        Ok(())
                    }
                };
            }
            if out.len() + RECORD > out.capacity() {
                return Ok(());
            }
            match self.stream.data().now_or_never() {
                Some(more) => next = more,
                None => return Ok(()),
            }
        }
    }
}

/// Send the request (`out`, then the rest of `body`) and read the first
/// response head. On `Retry`, `out` is unchanged.
async fn request(
    up: &mut Upstream,
    out: &mut Vec<u8>,
    body: &mut Body,
    ubuf: &mut Vec<u8>,
    snap: &Snapshot,
    retryable: bool,
) -> Result<(usize, ResponseHead), Fail> {
    let t = &snap.timeouts;
    let retry = retryable && up.reused;
    loop {
        write_keep(&mut up.stream, out, t.upstream)
            .await
            .map_err(|e| upstream_fail(&e, retry))?;
        if body.done {
            break;
        }
        out.clear();
        timeout(t.head, body.more(out))
            .await
            .unwrap_or(Err(Fail::Reject(408)))?;
    }
    response(up, ubuf, snap, retry).await
}

/// Read a response head into `ubuf`.
async fn response(
    up: &mut Upstream,
    ubuf: &mut Vec<u8>,
    snap: &Snapshot,
    retry: bool,
) -> Result<(usize, ResponseHead), Fail> {
    let (t, limit) = (snap.timeouts.upstream, snap.limits.upstream_buffer);
    match read_head(&mut up.stream, ubuf, limit, t, t, parse_response).await {
        Head::Ok(n, h) => Ok((n, h)),
        Head::Closed if retry => Err(Fail::Retry),
        Head::Closed | Head::Err(_) => Err(Fail::Upstream(502)),
        // Once a byte of the response was seen it is never retried.
        Head::Io(e) => Err(upstream_fail(&e, retry && ubuf.is_empty())),
    }
}

/// A timeout is not retried: the origin may still be working on the request.
fn upstream_fail(e: &io::Error, retry: bool) -> Fail {
    match e.kind() {
        io::ErrorKind::TimedOut => Fail::Upstream(504),
        _ if retry => Fail::Retry,
        _ => Fail::Upstream(502),
    }
}

/// `head`, parsed from `buf`, as an HTTP/2 response head.
fn response_head(buf: &[u8], head: &ResponseHead) -> Result<Response<()>, Fail> {
    let bad = Fail::Upstream(502);
    let mut resp = Response::new(());
    let Ok(status) = StatusCode::from_u16(head.status) else {
        return Err(bad);
    };
    *resp.status_mut() = status;
    let headers = resp.headers_mut();
    headers.reserve(head.headers().len());
    // One copy of the head, shared by all its values.
    let shared = Bytes::copy_from_slice(buf);
    for (name, value) in head.end_to_end(&shared) {
        let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name),
            HeaderValue::from_maybe_shared(shared.slice_ref(value)),
        ) else {
            return Err(bad);
        };
        headers.append(name, value);
    }
    if let Some(n) = head.content_length() {
        headers.insert(CONTENT_LENGTH, HeaderValue::from(n));
    }
    Ok(resp)
}

/// An upstream response being read: `buf[pos..]` is not yet passed on.
struct Source {
    up: Upstream,
    buf: Vec<u8>,
    pos: usize,
}

impl Source {
    /// Make sure there is something in `buf[pos..]`; false at EOF.
    async fn fill(
        &mut self,
        down: &mut SendStream<Bytes>,
        cap: usize,
        t: Duration,
    ) -> Result<bool, Fail> {
        if self.pos < self.buf.len() {
            return Ok(true);
        }
        self.pos = 0;
        if self.buf.capacity() == 0 {
            self.buf = take_buf(cap);
        }
        self.buf.clear();
        let read = self.up.stream.read_more(&mut self.buf, t);
        match unless_reset(|cx| down.poll_reset(cx).is_ready(), read).await? {
            Ok(n) => Ok(n > 0),
            Err(_) => Err(Fail::Reset(Reason::INTERNAL_ERROR)),
        }
    }

    /// Take the next `k` bytes of `buf[pos..]`.
    fn take(&mut self, k: usize) -> Bytes {
        let start = self.pos;
        self.pos += k;
        if k <= COPY_MAX || self.pos < self.buf.len() {
            return Bytes::copy_from_slice(&self.buf[start..self.pos]);
        }
        self.pos = 0;
        Bytes::from_owner(Lent(std::mem::take(&mut self.buf))).slice(start..)
    }
}

/// A read buffer lent to `h2`; back to this core's free list when sent.
struct Lent(Vec<u8>);

impl AsRef<[u8]> for Lent {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl Drop for Lent {
    fn drop(&mut self) {
        give_buf(std::mem::take(&mut self.0));
    }
}

/// Relay a response body; returns its payload bytes.
async fn relay(
    src: &mut Source,
    down: &mut SendStream<Bytes>,
    framing: BodyFraming,
    cap: usize,
    t: &Timeouts,
) -> Result<u64, Fail> {
    let cut_off = || Fail::Reset(Reason::INTERNAL_ERROR);
    let mut sent = 0;
    match framing {
        BodyFraming::None => {}
        BodyFraming::Length(length) => {
            while sent < length {
                if !src.fill(down, cap, t.upstream).await? {
                    return Err(cut_off());
                }
                let k = ((src.buf.len() - src.pos) as u64).min(length - sent);
                sent += k;
                send(down, src.take(k as usize), sent == length, t.write).await?;
            }
        }
        BodyFraming::Chunked => {
            let mut scanner = ChunkScanner::default();
            let mut decoded = Vec::new();
            let mut done = false;
            while !done {
                if !src.fill(down, cap, t.upstream).await? {
                    return Err(cut_off());
                }
                let used;
                (used, done) = scanner
                    .decode(&src.buf[src.pos..], &mut decoded)
                    .map_err(|_| cut_off())?;
                src.pos += used;
                sent += decoded.len() as u64;
                if done || !decoded.is_empty() {
                    let data = Bytes::copy_from_slice(&decoded);
                    decoded.clear();
                    send(down, data, done, t.write).await?;
                }
            }
        }
        BodyFraming::UntilClose => {
            while src.fill(down, cap, t.upstream).await? {
                let k = src.buf.len() - src.pos;
                sent += k as u64;
                send(down, src.take(k), false, t.write).await?;
            }
            send(down, Bytes::new(), true, t.write).await?;
        }
    }
    Ok(sent)
}

/// Send `data` as the client's flow control allows; `end` ends the stream.
///
/// Only what the window covers is handed to `h2`: a client that never opens
/// it is timed out here instead of leaving the data parked in `h2` for good.
async fn send(
    down: &mut SendStream<Bytes>,
    mut data: Bytes,
    end: bool,
    limit: Duration,
) -> Result<(), Fail> {
    while !data.is_empty() {
        down.reserve_capacity(data.len());
        if down.capacity() == 0 {
            let room = poll_fn(|cx| {
                loop {
                    match down.poll_capacity(cx) {
                        Poll::Ready(Some(Ok(0))) => {}
                        Poll::Ready(Some(Ok(_))) => return Poll::Ready(Ok(())),
                        Poll::Ready(_) => return Poll::Ready(Err(Fail::Cancelled)),
                        Poll::Pending => return Poll::Pending,
                    }
                }
            });
            timeout(limit, room)
                .await
                .unwrap_or(Err(Fail::Reset(Reason::CANCEL)))?;
        }
        let part = data.split_to(down.capacity().min(data.len()));
        down.send_data(part, end && data.is_empty())
            .map_err(|_| Fail::Cancelled)?;
        if end && data.is_empty() {
            return Ok(());
        }
    }
    if end {
        down.send_data(Bytes::new(), true)
            .map_err(|_| Fail::Cancelled)?;
    }
    Ok(())
}
