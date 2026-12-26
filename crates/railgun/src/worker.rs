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
use futures_util::future::{Either, select};

use crate::config::SharedConfig;
use crate::conn::{CoreCtx, serve};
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

/// `cpu`: pin the worker to this CPU, or `None` to let the scheduler place it.
pub fn spawn_worker(
    cpu: Option<usize>,
    listener: std::net::TcpListener,
    config: Arc<SharedConfig>,
    metrics: Arc<CoreMetrics>,
) -> io::Result<WorkerHandle> {
    let (tx, rx) = flume::bounded::<()>(1);
    let join = std::thread::Builder::new()
        .name("railgun-worker".into())
        .spawn(move || {
            let rt = build_runtime(cpu).expect("build worker runtime");
            rt.block_on(accept_loop(listener, config, metrics, rx));
        })?;
    Ok(WorkerHandle { join, shutdown: tx })
}

async fn accept_loop(
    listener: std::net::TcpListener,
    config: Arc<SharedConfig>,
    metrics: Arc<CoreMetrics>,
    shutdown: flume::Receiver<()>,
) {
    // A second handle on the same socket, for the nonblocking drain below.
    let queued = listener.try_clone().expect("clone listener");
    let listener = TcpListener::from_std(listener).expect("adopt listener");
    let ctx = CoreCtx::new(config, metrics.clone());
    // TCP_NODELAY is inherited from the listener (see `bind_reuseport`).
    let start = |stream: TcpStream| {
        bump(&metrics.accepts, 1);
        compio::runtime::spawn(serve(stream, ctx.clone())).detach();
    };
    // Multishot under io_uring: one submission yields every queued connection,
    // so a burst is accepted in one turn of the loop instead of one per turn.
    let cancel = CancelToken::new();
    let mut incoming = std::pin::pin!(listener.incoming().with_cancel(cancel.clone()));
    // One waiter for the shutdown message: the only cross-thread wake. Idle
    // connections are woken locally by `start_drain`.
    let mut stop = std::pin::pin!(shutdown.recv_async());
    loop {
        match select(incoming.next(), stop.as_mut()).await {
            Either::Left((Some(Ok(stream)), _)) => start(stream),
            // EMFILE/ENFILE and friends: back off instead of spinning on an
            // accept that fails at once (NGINX pauses accepts similarly).
            Either::Left((_, _)) => compio::time::sleep(Duration::from_millis(10)).await,
            Either::Right(_) => break,
        }
    }

    // Drain: stop accepting, but serve every connection already accepted by
    // the ring (dropping the stream would reset those), then the ones still
    // queued on the listener (closing it would reset them), then close it.
    ctx.start_drain();
    cancel.cancel();
    while let Some(Ok(stream)) = incoming.next().await {
        start(stream);
    }
    if queued.set_nonblocking(true).is_ok() {
        while let Ok((s, _)) = queued.accept() {
            if let Ok(stream) = TcpStream::from_std(s) {
                start(stream);
            }
        }
    }
    drop(queued);
    drop(listener);
    // In-flight exchanges finish; idle keepalive connections close at once.
    while ctx.active() > 0 {
        compio::time::sleep(Duration::from_millis(10)).await;
    }
}
