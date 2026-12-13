//! One pinned worker thread per core, each with its own compio runtime,
//! listener, upstream pool and metrics.

use std::collections::HashSet;
use std::io;
use std::sync::Arc;
use std::thread::JoinHandle;

use compio::io::AsyncWriteExt;
use compio::net::{TcpListener, TcpStream};
use compio::runtime::{Runtime, RuntimeBuilder};
use futures_util::future::{Either, select};

use crate::config::SharedConfig;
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

pub fn spawn_worker(
    cpu: usize,
    listener: std::net::TcpListener,
    config: Arc<SharedConfig>,
    metrics: Arc<CoreMetrics>,
) -> io::Result<WorkerHandle> {
    let (tx, rx) = flume::bounded::<()>(1);
    let join = std::thread::Builder::new()
        .name(format!("railgun-w{cpu}"))
        .spawn(move || {
            let rt = RuntimeBuilder::new()
                .thread_affinity(HashSet::from([cpu]))
                .build()
                .expect("build worker runtime");
            rt.block_on(accept_loop(listener, config, metrics, rx));
        })?;
    Ok(WorkerHandle { join, shutdown: tx })
}

async fn accept_loop(
    listener: std::net::TcpListener,
    _config: Arc<SharedConfig>,
    metrics: Arc<CoreMetrics>,
    shutdown: flume::Receiver<()>,
) {
    let listener = TcpListener::from_std(listener).expect("adopt listener");
    let mut stop = std::pin::pin!(shutdown.recv_async());
    loop {
        let accept = std::pin::pin!(listener.accept());
        match select(accept, stop.as_mut()).await {
            Either::Left((Ok((stream, _)), _)) => {
                bump(&metrics.accepts, 1);
                compio::runtime::spawn(placeholder(stream)).detach();
            }
            Either::Left((Err(_), _)) => continue,
            Either::Right(_) => return,
        }
    }
}

// Replaced by conn::serve in Task 9.
async fn placeholder(mut stream: TcpStream) {
    let _ = stream
        .write_all(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
        .await;
}
