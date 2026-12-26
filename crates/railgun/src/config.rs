//! Immutable configuration snapshots.
//!
//! The control thread parses and validates a new [`Snapshot`] and publishes
//! it through [`SharedConfig`]. Workers check one relaxed atomic per request
//! and take the mutex only when the generation changed, so the hot path does
//! no atomic read-modify-write.

use std::collections::HashMap;
use std::fmt;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::Deserialize;

/// Longest route host accepted (DNS names are at most 253 bytes).
const MAX_HOST: usize = 255;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UpstreamId(pub u16);

#[derive(Debug)]
pub struct Upstream {
    pub name: String,
    pub addrs: Vec<SocketAddr>,
}

#[derive(Debug, Clone)]
pub struct Limits {
    pub read_buffer: usize,
    pub upstream_buffer: usize,
    pub copy_buffer: usize,
    pub max_idle_per_member: usize,
}

#[derive(Debug, Clone)]
pub struct Timeouts {
    pub idle: Duration,
    pub head: Duration,
    pub write: Duration,
    pub upstream: Duration,
    pub connect: Duration,
    pub pool_idle: Duration,
}

/// The TLS listener. The certificate and key are read when the configuration
/// is, so a reload picks up renewed ones.
#[derive(Debug, Clone)]
pub struct Tls {
    pub listen: SocketAddr,
    pub config: Arc<rustls::ServerConfig>,
}

#[derive(Debug)]
pub struct Snapshot {
    pub generation: u64,
    pub listen: SocketAddr,
    pub admin: SocketAddr,
    pub tls: Option<Tls>,
    pub workers: Option<usize>,
    pub limits: Limits,
    pub timeouts: Timeouts,
    upstreams: Vec<Upstream>,
    routes: HashMap<Vec<u8>, UpstreamId>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ConfigError(pub String);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    server: ServerFile,
    tls: Option<TlsFile>,
    #[serde(default)]
    upstream: Vec<UpstreamFile>,
    #[serde(default)]
    route: Vec<RouteFile>,
    #[serde(default)]
    limits: LimitsFile,
    #[serde(default)]
    timeouts: TimeoutsFile,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ServerFile {
    listen: String,
    admin: String,
    workers: Option<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TlsFile {
    listen: String,
    cert: PathBuf,
    key: PathBuf,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpstreamFile {
    name: String,
    addrs: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RouteFile {
    host: String,
    upstream: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, default)]
struct LimitsFile {
    read_buffer: usize,
    upstream_buffer: usize,
    copy_buffer: usize,
    max_idle_per_member: usize,
}

impl Default for LimitsFile {
    fn default() -> Self {
        Self {
            read_buffer: 16 << 10,
            upstream_buffer: 16 << 10,
            copy_buffer: 64 << 10,
            max_idle_per_member: 512,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, default)]
struct TimeoutsFile {
    idle_ms: u64,
    head_ms: u64,
    write_ms: u64,
    upstream_ms: u64,
    connect_ms: u64,
    pool_idle_ms: u64,
}

impl Default for TimeoutsFile {
    fn default() -> Self {
        Self {
            idle_ms: 75_000,
            head_ms: 15_000,
            write_ms: 15_000,
            upstream_ms: 30_000,
            connect_ms: 5_000,
            pool_idle_ms: 30_000,
        }
    }
}

fn addr(s: &str, what: &str) -> Result<SocketAddr, ConfigError> {
    s.parse()
        .map_err(|_| ConfigError(format!("{what}: invalid address {s:?}")))
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ConfigError {}

impl Snapshot {
    pub fn from_toml(text: &str, generation: u64) -> Result<Snapshot, ConfigError> {
        let f: File = toml::from_str(text).map_err(|e| ConfigError(e.to_string()))?;
        if f.server.workers == Some(0) {
            return Err(ConfigError("server.workers must be at least 1".into()));
        }
        let mut upstreams = Vec::with_capacity(f.upstream.len());
        for u in &f.upstream {
            if upstreams.iter().any(|x: &Upstream| x.name == u.name) {
                return Err(ConfigError(format!("duplicate upstream {:?}", u.name)));
            }
            if u.addrs.is_empty() {
                return Err(ConfigError(format!("upstream {:?} has no addrs", u.name)));
            }
            let addrs = u
                .addrs
                .iter()
                .map(|a| addr(a, &format!("upstream {:?}", u.name)))
                .collect::<Result<_, _>>()?;
            upstreams.push(Upstream {
                name: u.name.clone(),
                addrs,
            });
        }
        if upstreams.len() > usize::from(u16::MAX) {
            return Err(ConfigError("too many upstreams".into()));
        }
        let mut routes = HashMap::with_capacity(f.route.len());
        for r in &f.route {
            let id = upstreams
                .iter()
                .position(|u| u.name == r.upstream)
                .ok_or_else(|| {
                    ConfigError(format!(
                        "route {:?}: unknown upstream {:?}",
                        r.host, r.upstream
                    ))
                })?;
            let host = r.host.to_ascii_lowercase().into_bytes();
            if host.is_empty() || host.len() > MAX_HOST {
                return Err(ConfigError(format!(
                    "route host {:?} has invalid length",
                    r.host
                )));
            }
            if routes.insert(host, UpstreamId(id as u16)).is_some() {
                return Err(ConfigError(format!("duplicate route host {:?}", r.host)));
            }
        }
        let tls = match &f.tls {
            Some(t) => Some(Tls {
                listen: addr(&t.listen, "tls.listen")?,
                config: crate::tls::load(&t.cert, &t.key)
                    .map_err(|e| ConfigError(format!("tls: {e}")))?,
            }),
            None => None,
        };
        let l = f.limits;
        let t = f.timeouts;
        Ok(Snapshot {
            generation,
            listen: addr(&f.server.listen, "server.listen")?,
            admin: addr(&f.server.admin, "server.admin")?,
            tls,
            workers: f.server.workers,
            limits: Limits {
                read_buffer: l.read_buffer,
                upstream_buffer: l.upstream_buffer,
                copy_buffer: l.copy_buffer,
                max_idle_per_member: l.max_idle_per_member,
            },
            timeouts: Timeouts {
                idle: Duration::from_millis(t.idle_ms),
                head: Duration::from_millis(t.head_ms),
                write: Duration::from_millis(t.write_ms),
                upstream: Duration::from_millis(t.upstream_ms),
                connect: Duration::from_millis(t.connect_ms),
                pool_idle: Duration::from_millis(t.pool_idle_ms),
            },
            upstreams,
            routes,
        })
    }

    /// Exact, ASCII case-insensitive host lookup; no allocation.
    pub fn route(&self, host_no_port: &[u8]) -> Option<UpstreamId> {
        if host_no_port.is_empty() || host_no_port.len() > MAX_HOST {
            return None;
        }
        let mut lower = [0u8; MAX_HOST];
        let key = &mut lower[..host_no_port.len()];
        key.copy_from_slice(host_no_port);
        key.make_ascii_lowercase();
        self.routes.get(&*key).copied()
    }

    pub fn upstream(&self, id: UpstreamId) -> &Upstream {
        &self.upstreams[id.0 as usize]
    }

    pub fn upstreams(&self) -> &[Upstream] {
        &self.upstreams
    }
}

/// The current snapshot, shared between the control thread and workers.
pub struct SharedConfig {
    generation: AtomicU64,
    current: Mutex<Arc<Snapshot>>,
}

impl SharedConfig {
    pub fn new(s: Snapshot) -> SharedConfig {
        SharedConfig {
            generation: AtomicU64::new(s.generation),
            current: Mutex::new(Arc::new(s)),
        }
    }

    pub fn publish(&self, s: Snapshot) {
        let generation = s.generation;
        *self.current.lock().unwrap() = Arc::new(s);
        self.generation.store(generation, Ordering::Release);
    }

    /// The current snapshot if its generation differs from `seen`.
    pub fn load_if_newer(&self, seen: u64) -> Option<Arc<Snapshot>> {
        // Relaxed is enough: the mutex below orders the snapshot read.
        if self.generation.load(Ordering::Relaxed) == seen {
            return None;
        }
        let s = self.current.lock().unwrap().clone();
        (s.generation != seen).then_some(s)
    }

    pub fn current(&self) -> Arc<Snapshot> {
        self.current.lock().unwrap().clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXAMPLE: &str = include_str!("../../../examples/railgun.toml");

    const MINIMAL: &str = r#"
[server]
listen = "127.0.0.1:0"
admin = "127.0.0.1:0"

[[upstream]]
name = "app"
addrs = ["127.0.0.1:9001", "127.0.0.1:9002"]

[[upstream]]
name = "api"
addrs = ["127.0.0.1:9003"]

[[route]]
host = "App.Test"
upstream = "app"

[[route]]
host = "api.test"
upstream = "api"
"#;

    fn err_of(text: &str) -> String {
        Snapshot::from_toml(text, 1).unwrap_err().0
    }

    #[test]
    fn parses_example_config() {
        let s = Snapshot::from_toml(EXAMPLE, 1).unwrap();
        assert_eq!(s.listen, "0.0.0.0:8080".parse().unwrap());
        assert_eq!(s.limits.read_buffer, 16384);
        assert_eq!(s.limits.max_idle_per_member, 512);
        assert_eq!(s.timeouts.idle, Duration::from_secs(75));
        assert_eq!(s.timeouts.connect, Duration::from_secs(5));
        let id = s.route(b"app.test").unwrap();
        assert_eq!(
            s.upstream(id).addrs,
            vec!["127.0.0.1:9001".parse().unwrap()]
        );
    }

    #[test]
    fn defaults_apply_when_sections_missing() {
        let s = Snapshot::from_toml(MINIMAL, 7).unwrap();
        assert_eq!(s.generation, 7);
        assert_eq!(s.workers, None);
        assert_eq!(s.limits.copy_buffer, 65536);
        assert_eq!(s.timeouts.head, Duration::from_secs(15));
        assert_eq!(s.timeouts.write, Duration::from_secs(15));
        assert_eq!(s.timeouts.upstream, Duration::from_secs(30));
        assert_eq!(s.timeouts.pool_idle, Duration::from_secs(30));
    }

    #[test]
    fn route_is_case_insensitive_and_exact() {
        let s = Snapshot::from_toml(MINIMAL, 1).unwrap();
        let app = s.route(b"app.test").unwrap();
        assert_eq!(s.route(b"APP.TEST"), Some(app));
        assert_eq!(s.upstream(app).name, "app");
        assert_eq!(s.upstream(s.route(b"api.test").unwrap()).name, "api");
        assert_eq!(s.route(b"app.test."), None);
        assert_eq!(s.route(b"sub.app.test"), None);
        assert_eq!(s.route(b""), None);
        assert_eq!(s.route(&[b'a'; 300]), None);
    }

    #[test]
    fn unknown_upstream_rejected() {
        let t = MINIMAL.replace("upstream = \"api\"", "upstream = \"nope\"");
        assert!(err_of(&t).contains("nope"));
    }

    #[test]
    fn duplicate_host_rejected() {
        let t = MINIMAL.replace("host = \"api.test\"", "host = \"APP.test\"");
        assert!(err_of(&t).contains("duplicate"), "{}", err_of(&t));
    }

    #[test]
    fn duplicate_upstream_name_rejected() {
        let t = MINIMAL.replace("name = \"api\"", "name = \"app\"");
        assert!(err_of(&t).contains("duplicate"));
    }

    #[test]
    fn upstream_without_addrs_rejected() {
        let t = MINIMAL.replace(r#"addrs = ["127.0.0.1:9003"]"#, "addrs = []");
        assert!(err_of(&t).contains("api"));
    }

    #[test]
    fn unparsable_addr_rejected() {
        let t = MINIMAL.replace("127.0.0.1:9003", "not-an-addr");
        assert!(err_of(&t).contains("not-an-addr"));
    }

    #[test]
    fn zero_workers_rejected() {
        let t = MINIMAL.replace(
            "admin = \"127.0.0.1:0\"",
            "admin = \"127.0.0.1:0\"\nworkers = 0",
        );
        assert!(err_of(&t).contains("workers"));
    }

    #[test]
    fn unknown_field_rejected() {
        let t = MINIMAL.replace("[server]", "[server]\nlisten_typo = 1");
        assert!(!err_of(&t).is_empty());
    }

    #[test]
    fn load_if_newer_returns_none_when_unchanged_and_some_after_publish() {
        let shared = SharedConfig::new(Snapshot::from_toml(MINIMAL, 1).unwrap());
        assert!(shared.load_if_newer(1).is_none());
        let first = shared.load_if_newer(0).unwrap();
        assert_eq!(first.generation, 1);

        shared.publish(Snapshot::from_toml(EXAMPLE, 2).unwrap());
        let next = shared.load_if_newer(1).unwrap();
        assert_eq!(next.generation, 2);
        assert!(shared.load_if_newer(2).is_none());
        assert_eq!(shared.current().generation, 2);
    }
}
