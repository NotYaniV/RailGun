//! One pinned worker thread per core, each with its own compio runtime,
//! listener, upstream pool and metrics.

use std::collections::HashSet;
use std::io;
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use compio::driver::ProactorBuilder;
use compio::net::{TcpListener, TcpStream};
use compio::runtime::{CancelToken, Runtime, RuntimeBuilder, StreamExt as _};
use futures_util::StreamExt as _;
use futures_util::future::{OptionFuture, join3};

use crate::config::SharedConfig;
use crate::conn::{CoreCtx, serve, serve_tls};
use crate::metrics::{CoreMetrics, bump};

pub struct WorkerHandle {
    pub join: JoinHandle<()>,
    pub shutdown: flume::Sender<()>,
}

/// The runtime a worker runs on, pinned to `cpu` if given. Must be built on
/// the thread that will run it.
///
/// Only that thread ever touches the ring, so the kernel is told so
/// (SINGLE_ISSUER) and left to run completions when the thread asks for them
/// (DEFER_TASKRUN) instead of interrupting it for each one. Both need Linux
/// 6.1; compio answers a refused ring with epoll, so an older kernel is asked
/// again for a plain ring first.
fn build_runtime(cpu: Option<usize>) -> io::Result<Runtime> {
    let mut b = RuntimeBuilder::new();
    if let Some(cpu) = cpu {
        b.thread_affinity(HashSet::from([cpu]));
    }
    let mut ring = ProactorBuilder::new();
    ring.single_issuer(true)
        .defer_taskrun(true)
        .taskrun_flag(true);
    let rt = b.with_proactor(ring).build()?;
    if rt.driver_type().is_iouring() {
        return Ok(rt);
    }
    b.with_proactor(ProactorBuilder::new()).build()
}

/// Name of the I/O driver compio selects on this machine.
pub fn driver_name() -> &'static str {
    match build_runtime(None) {
        Ok(rt) if rt.driver_type().is_iouring() => "io_uring",
        _ if cfg!(target_os = "linux") => "epoll",
        _ => "kqueue",
    }
}

/// Serve plaintext connections from `listener` and TLS ones from `tls`.
/// `cpu`: pin the worker to this CPU, or `None` to let the scheduler place it.
pub fn spawn_worker(
    cpu: Option<usize>,
    listener: std::net::TcpListener,
    tls: Option<std::net::TcpListener>,
    config: Arc<SharedConfig>,
    metrics: Arc<CoreMetrics>,
) -> io::Result<WorkerHandle> {
    let (tx, rx) = flume::bounded::<()>(1);
    let join = std::thread::Builder::new()
        .name("railgun-worker".into())
        .spawn(move || {
            let rt = build_runtime(cpu).expect("build worker runtime");
            rt.block_on(work(listener, tls, config, metrics, rx));
        })?;
    Ok(WorkerHandle { join, shutdown: tx })
}

async fn work(
    listener: std::net::TcpListener,
    tls: Option<std::net::TcpListener>,
    config: Arc<SharedConfig>,
    metrics: Arc<CoreMetrics>,
    shutdown: flume::Receiver<()>,
) {
    let ctx = CoreCtx::new(config, metrics.clone());
    let cancel = CancelToken::new();
    let plain = accept_all(listener, cancel.clone(), |stream| {
        bump(&metrics.accepts, 1);
        compio::runtime::spawn(serve(stream, ctx.clone())).detach();
    });
    let tls = tls.map(|listener| {
        accept_all(listener, cancel.clone(), |stream| {
            bump(&metrics.accepts, 1);
            compio::runtime::spawn(serve_tls(stream, ctx.clone())).detach();
        })
    });
    // One waiter for the shutdown message: the only cross-thread wake. Idle
    // connections are woken locally by `start_drain`.
    let stop = async {
        let _ = shutdown.recv_async().await;
        ctx.start_drain();
        cancel.clone().cancel();
    };
    join3(plain, OptionFuture::from(tls), stop).await;
    // In-flight exchanges finish; idle keepalive connections close at once.
    while ctx.active() > 0 {
        compio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Hand every connection arriving on `listener` to `start` until `cancel`,
/// then the ones that had already arrived by then, and close the listener.
///
/// TCP_NODELAY is inherited from the listener (see `bind_reuseport`).
async fn accept_all(
    listener: std::net::TcpListener,
    cancel: CancelToken,
    start: impl Fn(TcpStream),
) {
    // A second handle on the same socket, for the nonblocking drain below.
    let queued = listener.try_clone().expect("clone listener");
    let listener = TcpListener::from_std(listener).expect("adopt listener");
    // Multishot under io_uring: one submission yields every queued connection,
    // so a burst is accepted in one turn of the loop instead of one per turn.
    let mut incoming = std::pin::pin!(listener.incoming().with_cancel(cancel.clone()));
    loop {
        match incoming.next().await {
            Some(Ok(stream)) => start(stream),
            // Cancelled, and every connection the ring had accepted has been
            // served (dropping the stream earlier would reset those).
            _ if cancel.is_cancelled() => break,
            // EMFILE/ENFILE and friends: back off instead of spinning on an
            // accept that fails at once (NGINX pauses accepts similarly).
            _ => compio::time::sleep(Duration::from_millis(10)).await,
        }
    }
    // Serve what is still queued on the listener; closing it would reset them.
    if queued.set_nonblocking(true).is_ok() {
        while let Ok((s, _)) = queued.accept() {
            if let Ok(stream) = TcpStream::from_std(s) {
                start(stream);
            }
        }
    }
}
