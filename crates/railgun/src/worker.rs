//! One pinned worker thread per core, each with its own compio runtime,
//! listener, upstream pool and metrics.

use std::collections::HashSet;
use std::io;
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use compio::net::{TcpListener, TcpStream};
use compio::runtime::{Runtime, RuntimeBuilder};
use futures_util::future::{Either, select};

use crate::config::SharedConfig;
use crate::conn::{CoreCtx, serve};
use crate::metrics::{CoreMetrics, bump};

pub struct WorkerHandle {
    pub join: JoinHandle<()>,
    pub shutdown: flume::Sender<()>,
}

/// Name of the I/O driver compio selects on this machine.
pub fn driver_name() -> &'static str {
    match Runtime::new() {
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
            let mut b = RuntimeBuilder::new();
            if let Some(cpu) = cpu {
                b.thread_affinity(HashSet::from([cpu]));
            }
            let rt = b.build().expect("build worker runtime");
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
    // One waiter for the shutdown message: the only cross-thread wake. Idle
    // connections are woken locally by `start_drain`.
    let mut stop = std::pin::pin!(shutdown.recv_async());
    loop {
        let accept = std::pin::pin!(listener.accept());
        match select(accept, stop.as_mut()).await {
            Either::Left((Ok((stream, _)), _)) => {
                bump(&metrics.accepts, 1);
                let _ = stream.set_nodelay(true);
                compio::runtime::spawn(serve(stream, ctx.clone())).detach();
            }
            // EMFILE/ENFILE and friends: back off instead of spinning on an
            // accept that fails at once (NGINX pauses accepts similarly).
            Either::Left((Err(_), _)) => compio::time::sleep(Duration::from_millis(10)).await,
            Either::Right(_) => break,
        }
    }

    // Drain: stop accepting, but serve connections the kernel already queued
    // on this listener (closing it would reset them), then close it.
    ctx.start_drain();
    if queued.set_nonblocking(true).is_ok() {
        while let Ok((s, _)) = queued.accept() {
            bump(&metrics.accepts, 1);
            if let Ok(stream) = TcpStream::from_std(s) {
                let _ = stream.set_nodelay(true);
                compio::runtime::spawn(serve(stream, ctx.clone())).detach();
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
