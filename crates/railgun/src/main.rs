#![forbid(unsafe_code)]

//! The railgun binary: parse flags, bind one reuseport listener per worker,
//! pin a worker per core, then run the control thread (admin endpoint,
//! SIGHUP reload, SIGTERM/SIGINT graceful drain).

use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::{Duration, Instant};

use railgun::admin::serve_admin;
use railgun::config::{SharedConfig, Snapshot};
use railgun::cores::usable_cpus;
use railgun::listener::bind_reuseport;
use railgun::metrics::{CoreMetrics, DEFAULT_SAMPLE_EVERY};
use railgun::worker::{driver_name, spawn_worker};
use signal_hook::consts::{SIGHUP, SIGINT, SIGTERM};
use signal_hook::iterator::Signals;

const BACKLOG: i32 = 4096;
const DRAIN_DEADLINE: Duration = Duration::from_secs(30);
const USAGE: &str = "usage: railgun --config <path> [--workers N] [--require-io-uring] \
                     [--instrument=true|false] [--sample-rate N]";

struct Args {
    config: PathBuf,
    workers: Option<usize>,
    require_io_uring: bool,
    instrument: bool,
    sample_rate: u64,
}

fn parse_args() -> Result<Args, String> {
    let mut it = std::env::args().skip(1);
    let mut config = None;
    let mut a = Args {
        config: PathBuf::new(),
        workers: None,
        require_io_uring: false,
        instrument: true,
        sample_rate: DEFAULT_SAMPLE_EVERY,
    };
    let num = |v: Option<String>, flag: &str| -> Result<u64, String> {
        v.and_then(|v| v.parse().ok())
            .filter(|&n| n > 0)
            .ok_or_else(|| format!("{flag} needs a positive integer"))
    };
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--config" => config = it.next().map(PathBuf::from),
            "--workers" => a.workers = Some(num(it.next(), "--workers")? as usize),
            "--sample-rate" => a.sample_rate = num(it.next(), "--sample-rate")?,
            "--require-io-uring" => a.require_io_uring = true,
            "--instrument" | "--instrument=true" => a.instrument = true,
            "--instrument=false" => a.instrument = false,
            "-h" | "--help" => return Err(USAGE.into()),
            "-V" | "--version" => return Err(format!("railgun {}", env!("CARGO_PKG_VERSION"))),
            other => return Err(format!("unknown argument {other:?}\n{USAGE}")),
        }
    }
    a.config = config.ok_or(USAGE)?;
    Ok(a)
}

/// Raise the soft open-file limit as far as the hard limit allows (NGINX's
/// `worker_rlimit_nofile`; Go's runtime does the same at startup). Every
/// proxied connection holds two descriptors, so a default soft limit of 1024
/// caps the proxy near 500 concurrent clients. Returns the limit in effect.
fn raise_nofile() -> u64 {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
    let lim = getrlimit(Resource::Nofile);
    let cur = lim.current.unwrap_or(u64::MAX);
    let hard = lim.maximum.unwrap_or(u64::MAX);
    // macOS refuses an unlimited (or above kern.maxfilesperproc) soft limit,
    // so smaller targets follow the hard limit itself.
    for target in [hard, 1 << 20, 1 << 18, 1 << 16, 10240] {
        let target = target.min(hard);
        if target <= cur {
            break;
        }
        let new = Rlimit {
            current: Some(target),
            maximum: lim.maximum,
        };
        if setrlimit(Resource::Nofile, new).is_ok() {
            return target;
        }
    }
    cur
}

fn load(path: &Path, generation: u64) -> Result<Snapshot, String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    Snapshot::from_toml(&text, generation).map_err(|e| e.0)
}

fn main() -> ExitCode {
    let args = match parse_args() {
        Ok(a) => a,
        Err(msg) => {
            eprintln!("{msg}");
            return ExitCode::from(2);
        }
    };
    match run(args) {
        Ok(code) => code,
        Err(msg) => {
            eprintln!("railgun: {msg}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: Args) -> Result<ExitCode, String> {
    let nofile = raise_nofile();
    let snap = load(&args.config, 1)?;
    let driver = driver_name();
    if args.require_io_uring && driver != "io_uring" {
        return Err(format!(
            "--require-io-uring: driver is {driver} (kernel too old, or io_uring blocked by seccomp)"
        ));
    }

    let plan = usable_cpus();
    let cpus = &plan.cpus;
    let workers = args.workers.or(snap.workers).unwrap_or(cpus.len()).max(1);
    let pinned: Vec<Option<usize>> = (0..workers)
        .map(|i| plan.pin.then(|| cpus[i % cpus.len()]))
        .collect();
    let (listen, admin_addr) = (snap.listen, snap.admin);
    let tls_listen = snap.tls.as_ref().map(|t| t.listen);
    let shared = Arc::new(SharedConfig::new(snap));
    let sample_every = if args.instrument { args.sample_rate } else { 0 };

    let mut handles = Vec::with_capacity(workers);
    let mut metrics = Vec::with_capacity(workers);
    for &cpu in &pinned {
        let l = bind_reuseport(listen, BACKLOG).map_err(|e| format!("listen {listen}: {e}"))?;
        let tls = tls_listen
            .map(|a| bind_reuseport(a, BACKLOG).map_err(|e| format!("tls listen {a}: {e}")))
            .transpose()?;
        let m = Arc::new(CoreMetrics::new(sample_every));
        metrics.push(m.clone());
        handles.push(spawn_worker(cpu, l, tls, shared.clone(), m).map_err(|e| e.to_string())?);
    }

    let (reload_tx, reload_rx) = flume::unbounded::<()>();
    let (admin_bound, _admin) = serve_admin(admin_addr, metrics, reload_tx.clone())
        .map_err(|e| format!("admin {admin_addr}: {e}"))?;

    // Signals arrive on their own thread and are forwarded as messages, so the
    // control loop waits on one channel set.
    let mut signals =
        Signals::new([SIGHUP, SIGTERM, SIGINT]).map_err(|e| format!("signals: {e}"))?;
    let (stop_tx, stop_rx) = flume::bounded::<()>(1);
    std::thread::spawn(move || {
        for sig in signals.forever() {
            if sig == SIGHUP {
                let _ = reload_tx.send(());
            } else {
                let _ = stop_tx.try_send(());
            }
        }
    });

    eprintln!(
        "railgun {} listening on {listen}{} admin {admin_bound} workers={workers} cpus={pinned:?} \
         driver={driver} instrument={} sample_rate={} nofile={nofile}",
        env!("CARGO_PKG_VERSION"),
        tls_listen.map_or(String::new(), |a| format!(" tls {a}")),
        if args.instrument { "on" } else { "off" },
        args.sample_rate,
    );

    loop {
        let stop = flume::Selector::new()
            .recv(&reload_rx, |_| false)
            .recv(&stop_rx, |_| true)
            .wait();
        if stop {
            break;
        }
        let next = shared.current().generation + 1;
        match load(&args.config, next) {
            // The TLS listener stays open, so it needs its certificate.
            Ok(s) if s.tls.as_ref().map(|t| t.listen) != tls_listen => {
                eprintln!(
                    "railgun: reload failed, keeping current config: tls.listen changes need a restart"
                );
            }
            Ok(s) => {
                if s.listen != listen || s.admin != admin_addr {
                    eprintln!("railgun: reload: listen/admin changes need a restart; ignored");
                }
                shared.publish(s);
                eprintln!("railgun: reloaded config (generation {next})");
            }
            Err(e) => eprintln!("railgun: reload failed, keeping current config: {e}"),
        }
    }

    eprintln!("railgun: draining");
    for h in &handles {
        let _ = h.shutdown.send(());
    }
    let deadline = Instant::now() + DRAIN_DEADLINE;
    for h in handles {
        while !h.join.is_finished() {
            if Instant::now() >= deadline {
                eprintln!("railgun: drain deadline passed; exiting with connections open");
                return Ok(ExitCode::FAILURE);
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let _ = h.join.join();
    }
    eprintln!("railgun: stopped");
    Ok(ExitCode::SUCCESS)
}
