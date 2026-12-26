//! The downstream connection: an HTTP/1.1 keepalive loop, one exchange at a
//! time, written as straight-line async code on its owning core.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use compio::net::TcpStream;
use futures_util::future::{Either, select};
use railgun_http::{
    BodyFraming, HeadError, RequestHead, ResponseHead, append_error_response, append_request_head,
    append_response_head, append_response_head_dechunked, parse_request, parse_response,
};

use crate::config::{SharedConfig, Snapshot};
use crate::metrics::{CoreMetrics, bump};
use crate::pool::{Pool, Upstream};
use crate::relay::{Chunks, Duplex, Io, Side, relay_body, tunnel, write_keep};
use crate::tls::TlsStream;

/// How long to wait for an origin's `100 Continue` before sending the body
/// anyway (RFC 9110 10.1.1: a client may not wait indefinitely either).
const EXPECT_WAIT: Duration = Duration::from_secs(1);

/// Initial capacity of a connection's write buffer (heads and small bodies).
const OUT_BUF: usize = 4096;

/// Core-local "drain started" broadcast to idle keepalive connections.
/// Everything happens on the owning core's thread: no lock, no atomic, and no
/// cross-thread wake (waking hundreds of tasks from another thread can fill
/// the runtime's remote queue while that thread holds a lock the core needs).
#[derive(Default)]
pub(crate) struct Drain {
    on: Cell<bool>,
    /// One slot per waiting connection; freed slots are reused.
    wakers: RefCell<Vec<Option<Waker>>>,
    free: RefCell<Vec<usize>>,
}

impl Drain {
    fn start(&self) {
        self.on.set(true);
        for w in self.wakers.borrow_mut().iter_mut().filter_map(Option::take) {
            w.wake();
        }
    }

    pub(crate) fn wait(&self) -> DrainWait<'_> {
        DrainWait {
            drain: self,
            slot: None,
        }
    }
}

pub(crate) struct DrainWait<'a> {
    drain: &'a Drain,
    slot: Option<usize>,
}

impl Future for DrainWait<'_> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let d = self.drain;
        if d.on.get() {
            return Poll::Ready(());
        }
        let mut wakers = d.wakers.borrow_mut();
        match self.slot {
            Some(i) => wakers[i] = Some(cx.waker().clone()),
            None => {
                let i = d.free.borrow_mut().pop().unwrap_or_else(|| {
                    wakers.push(None);
                    wakers.len() - 1
                });
                wakers[i] = Some(cx.waker().clone());
                self.slot = Some(i);
            }
        }
        Poll::Pending
    }
}

impl Drop for DrainWait<'_> {
    fn drop(&mut self) {
        if let Some(i) = self.slot {
            self.drain.wakers.borrow_mut()[i] = None;
            self.drain.free.borrow_mut().push(i);
        }
    }
}

/// Per-core state shared by every connection task on that core.
pub struct CoreCtx {
    pub pool: Pool,
    pub shared: Arc<SharedConfig>,
    /// The core's current snapshot. Each exchange clones the `Rc` (non-atomic)
    /// and keeps it for the whole exchange; cloning the inner `Arc` per
    /// request would bounce its refcount cache line between cores.
    pub snapshot: RefCell<Rc<Arc<Snapshot>>>,
    pub metrics: Arc<CoreMetrics>,
    /// Read and write buffers of closed client connections.
    conn_bufs: RefCell<Vec<(Vec<u8>, Vec<u8>)>>,
    pub(crate) drain: Drain,
    active: Cell<usize>,
}

/// Counts a connection task as active for as long as it lives.
struct ActiveGuard(Rc<CoreCtx>);

impl ActiveGuard {
    fn new(ctx: Rc<CoreCtx>) -> Self {
        ctx.active.set(ctx.active.get() + 1);
        Self(ctx)
    }
}

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.0.active.set(self.0.active.get() - 1);
    }
}

impl CoreCtx {
    pub fn new(shared: Arc<SharedConfig>, metrics: Arc<CoreMetrics>) -> Rc<CoreCtx> {
        let snap = shared.current();
        let pool = Pool::new(
            snap.limits.max_idle_per_member,
            snap.timeouts.pool_idle,
            snap.timeouts.connect,
        );
        Rc::new(CoreCtx {
            pool,
            shared,
            snapshot: RefCell::new(Rc::new(snap)),
            metrics,
            conn_bufs: RefCell::default(),
            drain: Drain::default(),
            active: Cell::new(0),
        })
    }

    /// Stop keeping connections alive: each closes after its current exchange.
    /// Must be called on the core's own thread (the accept loop does).
    pub fn start_drain(&self) {
        self.drain.start();
    }

    /// Connection tasks still running on this core.
    pub fn active(&self) -> usize {
        self.active.get()
    }

    /// The snapshot for the next exchange, picking up a reload if one landed.
    pub fn snapshot(&self) -> Rc<Arc<Snapshot>> {
        let current = self.snapshot.borrow().generation;
        if let Some(next) = self.shared.load_if_newer(current) {
            self.pool.prune(&next);
            *self.snapshot.borrow_mut() = Rc::new(next);
        }
        self.snapshot.borrow().clone()
    }
}

thread_local! {
    /// Upstream-side buffers not in use on this core.
    static BUFS: RefCell<Vec<Vec<u8>>> = const { RefCell::new(Vec::new()) };
}

/// An upstream-side buffer for one exchange, from this core's free list.
pub(crate) fn take_buf(cap: usize) -> Vec<u8> {
    match BUFS.with_borrow_mut(Vec::pop) {
        Some(b) if b.capacity() >= cap => b,
        _ => Vec::with_capacity(cap),
    }
}

pub(crate) fn give_buf(mut b: Vec<u8>) {
    b.clear();
    // Not reachable while the thread is being torn down: just free it then.
    let _ = BUFS.try_with(|bufs| {
        let mut bufs = bufs.borrow_mut();
        if bufs.len() < 64 {
            bufs.push(b);
        }
    });
}

/// Outcome of reading a message head.
pub(crate) enum Head<H> {
    Ok(usize, H),
    /// Clean close before any byte of a new message.
    Closed,
    Err(HeadError),
    /// I/O failure, including a timeout (`TimedOut`), idle or mid-head.
    Io(io::Error),
}

pub(crate) type ParseFn<H> = fn(&[u8]) -> Result<Option<(usize, H)>, HeadError>;

/// Read until `parse` finds a complete head in `buf`, which keeps any bytes
/// already read. A head that does not fit in `limit` bytes is `HeadTooLarge`.
/// `first_byte_timeout` bounds the wait for the first byte; `head_timeout` is
/// a deadline for the whole head from then on, so a client trickling one byte
/// at a time cannot hold the connection (slowloris).
pub(crate) async fn read_head<H>(
    s: &mut impl Io,
    buf: &mut Vec<u8>,
    limit: usize,
    first_byte_timeout: Duration,
    head_timeout: Duration,
    parse: ParseFn<H>,
) -> Head<H> {
    // Taken only when a head spans more than one read: the common case (the
    // whole head in one read) never reads the clock here.
    let mut deadline: Option<Instant> = None;
    loop {
        match parse(buf) {
            Ok(Some((n, h))) => return Head::Ok(n, h),
            Ok(None) => {}
            Err(e) => return Head::Err(e),
        }
        if buf.len() >= limit || buf.len() == buf.capacity() {
            return Head::Err(HeadError::HeadTooLarge);
        }
        let t = if buf.is_empty() {
            first_byte_timeout
        } else {
            let d = *deadline.get_or_insert_with(|| Instant::now() + head_timeout);
            let left = d.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Head::Io(io::ErrorKind::TimedOut.into());
            }
            left
        };
        match s.read_more(buf, t).await {
            Ok(0) if buf.is_empty() => return Head::Closed,
            Ok(0) => return Head::Io(io::ErrorKind::UnexpectedEof.into()),
            Ok(_) => {}
            Err(e) => return Head::Io(e),
        }
    }
}

/// Read until `buf` holds `n` bytes (`n` within its capacity), all within
/// `timeout`.
async fn fill_to(
    s: &mut impl Io,
    buf: &mut Vec<u8>,
    n: usize,
    timeout: Duration,
) -> io::Result<()> {
    let deadline = Instant::now() + timeout;
    while buf.len() < n {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(io::ErrorKind::TimedOut.into());
        }
        if s.read_more(buf, left).await? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
    }
    Ok(())
}

/// Answer with an error; the connection is closed after it.
async fn send_error(
    down: &mut impl Io,
    out: &mut Vec<u8>,
    status: u16,
    t: Duration,
    m: &CoreMetrics,
) {
    out.clear();
    append_error_response(out, status);
    m.response(status);
    bump(&m.bytes_out, out.len() as u64);
    let _ = down.write_last(out, t).await;
}

/// Serve one downstream connection until it closes or must be closed.
///
/// The connection counts as active from this call, not from the first poll:
/// a drain must also wait for tasks spawned but not yet run.
pub fn serve(down: TcpStream, ctx: Rc<CoreCtx>) -> impl Future<Output = ()> {
    let active = ActiveGuard::new(ctx);
    async move { with_buffers(down, &active.0).await }
}

/// [`serve`] for a connection accepted on the TLS listener.
pub fn serve_tls(down: TcpStream, ctx: Rc<CoreCtx>) -> impl Future<Output = ()> {
    let active = ActiveGuard::new(ctx);
    async move {
        let snap = active.0.snapshot();
        let Some(tls) = &snap.tls else { return };
        let accepted = TlsStream::accept(down, tls.config.clone(), snap.timeouts.head).await;
        drop(snap);
        match accepted {
            // Boxed: its state is large, and every TLS connection's task
            // would reserve room for it.
            Ok(down) if down.is_h2() => Box::pin(crate::h2::serve(down, &active.0)).await,
            Ok(down) => with_buffers(down, &active.0).await,
            Err(_) => {}
        }
    }
}

async fn with_buffers(down: impl Io + Duplex, ctx: &CoreCtx) {
    let read_cap = ctx.snapshot.borrow().limits.read_buffer;
    let recycled = ctx.conn_bufs.borrow_mut().pop();
    let (mut rbuf, mut out) = match recycled {
        // Exactly: the capacity bounds a request head and a buffered body.
        Some((r, o)) if r.capacity() == read_cap => (r, o),
        _ => (Vec::with_capacity(read_cap), Vec::with_capacity(OUT_BUF)),
    };
    run(down, ctx, &mut rbuf, &mut out).await;
    // One that grew carrying a large first write is not worth keeping.
    if out.capacity() <= 2 * OUT_BUF {
        rbuf.clear();
        out.clear();
        let mut bufs = ctx.conn_bufs.borrow_mut();
        if bufs.len() < 64 {
            bufs.push((rbuf, out));
        }
    }
}

async fn run(mut down: impl Io + Duplex, ctx: &CoreCtx, rbuf: &mut Vec<u8>, out: &mut Vec<u8>) {
    let m = &*ctx.metrics;
    let mut first = true;
    loop {
        let snap = ctx.snapshot();
        let t = &snap.timeouts;
        let idle = if first { t.head } else { t.idle };
        // An idle keepalive connection (no byte of a next request yet) is
        // closed as soon as the worker drains. A new connection's first
        // request is always served.
        let drainable = !first && rbuf.is_empty();
        first = false;

        let head = {
            let head = std::pin::pin!(read_head(
                &mut down,
                rbuf,
                snap.limits.read_buffer,
                idle,
                t.head,
                parse_request,
            ));
            if drainable {
                match select(head, std::pin::pin!(ctx.drain.wait())).await {
                    Either::Left((h, _)) => h,
                    Either::Right(_) => return,
                }
            } else {
                head.await
            }
        };
        let (hlen, req) = match head {
            Head::Ok(n, h) => (n, h),
            Head::Closed | Head::Io(_) => return,
            Head::Err(e) => return send_error(&mut down, out, e.status(), t.write, m).await,
        };

        let start = m.request().then(Instant::now);
        bump(&m.bytes_in, hlen as u64);

        if req.method.get(rbuf) == b"CONNECT" {
            return send_error(&mut down, out, 405, t.write, m).await;
        }
        if req.host.is_empty() {
            return send_error(&mut down, out, 400, t.write, m).await;
        }
        let Some(route) = snap.route(req.host_no_port(rbuf)) else {
            return send_error(&mut down, out, 502, t.write, m).await;
        };

        out.clear();
        append_request_head(out, rbuf, &req);
        let is_head = req.method.get(rbuf) == b"HEAD";
        rbuf.drain(..hlen);

        // A body that fits the read buffer is read in full, under one
        // deadline, before an upstream connection is taken: a client
        // trickling it cannot hold an origin worker (NGINX's request
        // buffering, for small bodies). Expect: 100-continue bodies are
        // left to the origin's verdict.
        if let BodyFraming::Length(n) = req.framing
            && !req.expect_continue
            && (rbuf.len() as u64) < n
            && n <= rbuf.capacity() as u64
        {
            match fill_to(&mut down, rbuf, n as usize, t.head).await {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::TimedOut => {
                    return send_error(&mut down, out, 408, t.write, m).await;
                }
                Err(_) => return,
            }
        }

        let mut up = match ctx.pool.acquire(route, &snap.upstream(route).addrs).await {
            Ok(u) => u,
            Err(_) => {
                bump(&m.upstream_errors, 1);
                return send_error(&mut down, out, 502, t.write, m).await;
            }
        };
        if !up.reused {
            bump(&m.upstream_connects, 1);
        }
        let mut ubuf = take_buf(snap.limits.copy_buffer.max(snap.limits.upstream_buffer));
        let mut result = exchange(
            &mut down, &mut up, &req, is_head, &snap, rbuf, &mut ubuf, out, m,
        )
        .await;
        if let Err(Fail::Retry) = result {
            // The pooled connection was stale (the origin closed it while
            // idle). `out` still holds the request head; replay it once on a
            // fresh connection, which is never itself retried (`reused` is
            // false).
            ubuf.clear();
            result = match ctx.pool.connect(up.member()).await {
                Ok(fresh) => {
                    bump(&m.upstream_connects, 1);
                    up = fresh;
                    exchange(
                        &mut down, &mut up, &req, is_head, &snap, rbuf, &mut ubuf, out, m,
                    )
                    .await
                }
                Err(_) => Err(Fail::Status(502)),
            };
        }
        if let Some(start) = start {
            m.latency(start.elapsed());
        }
        match result {
            Ok(Done::Upgraded) => {
                let cap = snap.limits.copy_buffer;
                return tunnel(down, up.stream, ubuf, std::mem::take(rbuf), t.idle, cap).await;
            }
            Ok(Done::Exchanged {
                client_keep,
                upstream_keep,
            }) => {
                // An origin that sent bytes past its response is out of sync;
                // its next "response" would belong to nobody.
                if upstream_keep && ubuf.is_empty() {
                    ctx.pool.release(up);
                }
                give_buf(ubuf);
                if !client_keep || ctx.drain.on.get() {
                    return;
                }
            }
            Err(fail) => {
                give_buf(ubuf);
                if let Fail::Status(s) = fail {
                    bump(&m.upstream_errors, 1);
                    send_error(&mut down, out, s, t.write, m).await;
                }
                return;
            }
        }
    }
}

enum Done {
    Exchanged {
        client_keep: bool,
        upstream_keep: bool,
    },
    /// A 101 was forwarded: both connections now belong to a tunnel.
    Upgraded,
}

enum Fail {
    /// Nothing was sent to the client yet: answer with this status.
    Status(u16),
    /// The response was already started (or the client broke off): close.
    Abort,
    /// A reused upstream failed before any response byte, for a request that
    /// is safe to replay: retry once on a fresh connection.
    Retry,
}

/// One request/response exchange over an acquired upstream connection.
#[allow(clippy::too_many_arguments)]
async fn exchange(
    down: &mut impl Io,
    up: &mut Upstream,
    req: &RequestHead,
    is_head: bool,
    snap: &Snapshot,
    rbuf: &mut Vec<u8>,
    ubuf: &mut Vec<u8>,
    out: &mut Vec<u8>,
    m: &CoreMetrics,
) -> Result<Done, Fail> {
    let t = &snap.timeouts;
    let has_body = !matches!(req.framing, BodyFraming::None | BodyFraming::Length(0));
    // Replaying is safe only if the origin cannot have acted on the request:
    // a reused connection, an idempotent method, no body (a streamed body is
    // gone once relayed), and no response byte seen. A timeout is not
    // retried: the origin may still be working on it.
    // A forwarded 1xx is a response byte seen: it clears this.
    let retryable = Cell::new(up.reused && req.idempotent && !has_body);
    let upstream_fail = |e: &io::Error| {
        if e.kind() == io::ErrorKind::TimedOut {
            Fail::Status(504)
        } else if retryable.get() {
            Fail::Retry
        } else {
            Fail::Status(502)
        }
    };

    // HTTP/1.0 clients get no 1xx (RFC 9110 15.2) and no chunked framing.
    let http10 = req.minor_version == 0;
    // A body goes out in the same write as the head (by relay_body), unless
    // the head must go first to await the origin's 100 Continue.
    if !has_body || req.expect_continue {
        // `write_keep`: on a stale connection the head is replayed from `out`.
        write_keep(&mut up.stream, out, t.upstream)
            .await
            .map_err(|e| upstream_fail(&e))?;
        if has_body {
            out.clear(); // sent; never replayed (a body is not retryable)
        }
    }

    let mut early: Option<(usize, ResponseHead)> = None;
    let mut client_keep = req.keep_alive;

    if req.expect_continue && has_body && rbuf.is_empty() {
        // Wait briefly for the origin's verdict before asking the client for
        // the body.
        match read_head(
            &mut up.stream,
            ubuf,
            snap.limits.upstream_buffer,
            EXPECT_WAIT,
            t.upstream,
            parse_response,
        )
        .await
        {
            Head::Ok(n, h) if h.status == 100 => {
                if !http10 {
                    out.extend_from_slice(&ubuf[..n]);
                    down.write_buf(out, t.write)
                        .await
                        .map_err(|_| Fail::Abort)?;
                }
                ubuf.drain(..n);
            }
            Head::Ok(n, h) => {
                // Final response without wanting the body: the client's
                // unsent body makes the connection unusable afterwards.
                client_keep = false;
                early = Some((n, h));
            }
            // No 100 within EXPECT_WAIT: send the body anyway.
            Head::Io(e) if e.kind() == io::ErrorKind::TimedOut => {}
            Head::Closed | Head::Err(_) => return Err(Fail::Status(502)),
            Head::Io(e) => return Err(upstream_fail(&e)),
        }
    }

    let mut upstream_keep = true;
    if early.is_none() && has_body {
        let framing = req.framing;
        match relay_body(
            down,
            t.head,
            &mut up.stream,
            t.upstream,
            framing,
            Chunks::Keep,
            out,
            rbuf,
            false,
        )
        .await
        {
            Ok(n) => bump(&m.bytes_in, n),
            Err(e) => {
                return Err(match e.side {
                    Side::Src => Fail::Abort, // client broke off its own request
                    Side::Dst => upstream_fail(&e.err),
                });
            }
        }
    } else if early.is_some() && has_body {
        upstream_keep = false;
    }

    // Response head, forwarding any interim (1xx) responses.
    let (n, resp) = loop {
        let (n, resp) = match early.take() {
            Some(v) => v,
            None => match read_head(
                &mut up.stream,
                ubuf,
                snap.limits.upstream_buffer,
                t.upstream,
                t.upstream,
                parse_response,
            )
            .await
            {
                Head::Ok(n, h) => (n, h),
                Head::Closed if retryable.get() && ubuf.is_empty() => return Err(Fail::Retry),
                Head::Closed | Head::Err(_) => return Err(Fail::Status(502)),
                // A cut-off head (bytes seen, then EOF) is UnexpectedEof, so
                // ubuf is non-empty only on errors that are never retried.
                Head::Io(e) if ubuf.is_empty() => return Err(upstream_fail(&e)),
                Head::Io(e) if e.kind() == io::ErrorKind::TimedOut => {
                    return Err(Fail::Status(504));
                }
                Head::Io(_) => return Err(Fail::Status(502)),
            },
        };
        if resp.informational() && resp.status != 101 {
            if !http10 {
                out.clear();
                out.extend_from_slice(&ubuf[..n]);
                down.write_buf(out, t.write)
                    .await
                    .map_err(|_| Fail::Abort)?;
                retryable.set(false);
            }
            ubuf.drain(..n);
            continue;
        }
        break (n, resp);
    };

    if resp.status == 101 {
        // Only an upgrade the client asked for may be switched to.
        if !req.upgrade || !resp.upgrade {
            return Err(Fail::Status(502));
        }
        out.clear();
        append_response_head(out, ubuf, &resp, false);
        ubuf.drain(..n);
        bump(&m.bytes_out, out.len() as u64);
        down.write_buf(out, t.write)
            .await
            .map_err(|_| Fail::Abort)?;
        return Ok(Done::Upgraded);
    }

    let framing = resp.framing(if is_head { b"HEAD" } else { b"GET" });
    if framing == BodyFraming::UntilClose || !resp.keep_alive {
        upstream_keep = false;
    }
    // A 1.0 client cannot take chunked framing: send the payload and end it
    // by closing.
    let chunks = if http10 && framing == BodyFraming::Chunked {
        Chunks::Decode
    } else {
        Chunks::Keep
    };
    if framing == BodyFraming::UntilClose || chunks == Chunks::Decode {
        client_keep = false;
    }
    out.clear();
    if chunks == Chunks::Decode {
        append_response_head_dechunked(out, ubuf, &resp);
    } else {
        append_response_head(out, ubuf, &resp, !client_keep);
    }
    ubuf.drain(..n);
    m.response(resp.status);
    bump(&m.bytes_out, out.len() as u64);

    // The head goes out with the first body bytes in one write.
    let body = relay_body(
        &mut up.stream,
        t.upstream,
        down,
        t.write,
        framing,
        chunks,
        out,
        ubuf,
        !client_keep,
    )
    .await
    .map_err(|_| Fail::Abort)?;
    bump(&m.bytes_out, body);

    Ok(Done::Exchanged {
        client_keep,
        upstream_keep,
    })
}
