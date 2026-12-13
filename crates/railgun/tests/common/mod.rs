//! Shared helpers for integration tests: an in-process proxy and test origins.
#![allow(dead_code)]

use std::net::SocketAddr;
use std::sync::Arc;

use railgun::config::{SharedConfig, Snapshot};
use railgun::listener::bind_reuseport;
use railgun::metrics::CoreMetrics;
use railgun::worker::{WorkerHandle, spawn_worker};

pub struct TestProxy {
    pub addr: SocketAddr,
    pub config: Arc<SharedConfig>,
    pub metrics: Vec<Arc<CoreMetrics>>,
    workers: Vec<WorkerHandle>,
}

impl Drop for TestProxy {
    fn drop(&mut self) {
        for w in &self.workers {
            let _ = w.shutdown.send(());
        }
        for w in self.workers.drain(..) {
            let _ = w.join.join();
        }
    }
}

/// Start `workers` in-process workers sharing one reuseport port on 127.0.0.1.
/// `config_toml`'s `listen` is ignored; an ephemeral port is used.
pub fn start_proxy(config_toml: &str, workers: usize) -> TestProxy {
    let snapshot = Snapshot::from_toml(config_toml, 1).expect("test config");
    let config = Arc::new(SharedConfig::new(snapshot));
    let first = bind_reuseport("127.0.0.1:0".parse().unwrap(), 1024).unwrap();
    let addr = first.local_addr().unwrap();
    let mut listeners = vec![first];
    for _ in 1..workers {
        listeners.push(bind_reuseport(addr, 1024).unwrap());
    }
    let mut handles = Vec::new();
    let mut metrics = Vec::new();
    for (i, l) in listeners.into_iter().enumerate() {
        let m = Arc::new(CoreMetrics::default());
        metrics.push(m.clone());
        // CPU 0 for every worker keeps tests independent of the host's cores.
        let _ = i;
        handles.push(spawn_worker(0, l, config.clone(), m).unwrap());
    }
    TestProxy {
        addr,
        config,
        metrics,
        workers: handles,
    }
}

pub const NO_ROUTES: &str = r#"
[server]
listen = "127.0.0.1:0"
admin = "127.0.0.1:0"
"#;

/// A TCP server that accepts and holds connections, counting them.
pub fn start_counting_origin() -> (SocketAddr, Arc<std::sync::atomic::AtomicUsize>) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let c = count.clone();
    std::thread::spawn(move || {
        let mut held = Vec::new();
        for s in l.incoming().flatten() {
            c.fetch_add(1, Ordering::SeqCst);
            held.push(s);
        }
    });
    (addr, count)
}

/// An address nothing listens on (connections are refused).
pub fn dead_addr() -> SocketAddr {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap()
}
