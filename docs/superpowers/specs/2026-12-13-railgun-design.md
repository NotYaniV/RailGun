# Railgun (Rust) — Design Spec

Date: 2026-12-13
Status: Draft 1
Predecessor: `2026-08-30-railgun-design.md` (the Go version, now `railgun-go`,
repo `NotYaniV/RailGun-GO`). Read it for the methodology; this document only
restates what changes.

## 1. Intent

Railgun is an HTTP reverse proxy written in Rust whose reason to exist is to be
**substantially faster than NGINX** on the same hardware, while being at least
as safe.

It serves two purposes, in order:

1. **A credible, published performance result** — rigorous enough that an
   experienced systems engineer reading it cannot dismiss it. This is the
   portfolio piece the author uses for job hunting.
2. **A proxy people actually deploy.** After the numbers are hit, it is marketed
   (LinkedIn, X, and similar) and grows the features operators want that NGINX
   open source does not have.

The order matters. Purpose 2 depends on purpose 1: nobody adopts "faster than
NGINX" unless the claim survives scrutiny.

## 2. Goals

**Performance is the deciding criterion for every design decision, with one
hard constraint: no decision may weaken security.** When the fast option and
the safe option conflict, the safe option wins and the cost is recorded.

### 2.1 The headline numbers

Two numbers are published. The first is the headline.

| | Headline (HTTPS) | Architecture ceiling (plaintext) |
|---|---|---|
| Protocol | TLS 1.3, HTTP/1.1 **and** HTTP/2 downstream | HTTP/1.1 downstream, no TLS |
| Upstream | plaintext HTTP/1.1 keepalive | plaintext HTTP/1.1 keepalive |
| Why it exists | the realistic deployment; what readers care about | shows how far the architecture alone goes, with crypto removed from the critical path |

The HTTPS number is the headline because a plaintext-only win invites the
correct objection that nobody deploys plaintext at the edge. The plaintext
number is published alongside it because it is where the architecture (fewer
syscalls, no cross-core sharing) shows most clearly.

### 2.2 Targets

Measured against NGINX on identical hardware, identical cores, identical
workload, with NGINX tuned to its documented best practice (§7.3):

- **Gate 1 (first milestone): ≥ +20% requests/sec and lower p99 / p99.9** on the
  headline HTTPS workload. +10–20% was the user's starting goal; it is treated as
  a floor, not the destination.
- **Stretch: as far past Gate 1 as the experiments in §6 can take it.** The
  plaintext ceiling is expected to show a larger gap than HTTPS, since TLS
  crypto cost is roughly the same for both proxies and compresses the
  difference.
- **CPU-seconds per million requests ≤ NGINX's.** RPS gained by burning more
  CPU is not a win; this metric separates "faster" from "given more cores".

Any delta smaller than the rig's measured noise floor is reported as
"unmeasurable on this rig", never as a win (methodology carried over from the
Go spec §4.2).

### 2.3 Gate 1, precisely (my call)

Gate 1 is met when **all** of the following hold on **W1 tls-h1 and W1 tls-h2**
(the two headline cells), median of ≥5 runs, each delta above both the noise
floor and the inter-run spread:

1. **Sustained throughput ≥ +20%.** Sustained throughput = the highest fixed
   request rate at which p99 stays ≤ 5 ms with zero errors, found by a rate
   sweep (fixed-rate steps, coordinated-omission-free). Open-loop maximum
   throughput is reported separately but is not the gate. The harness gains a
   rate-sweep mode in R0.
2. **p99 lower than NGINX** at 70% of NGINX's sustained throughput.
3. **CPU-seconds per million requests ≤ NGINX's** at that same rate. Part of
   the gate, not just reported.

**Gate 1 is checked at two core counts: 4 proxy cores and 2 proxy cores.**
The 2-core cell exists because the realistic small deployment is a 2-vCPU
cloud instance (e.g. AWS `t4g.micro`/`t4g.small`, Graviton ARM64), and the
operator there wants the performance just as much (user requirement,
2026-12-13). See §4.1.

p99.9 is reported for every cell but is not gating: on a cloud rig its
difference is often below the noise floor, and a gate that is unmeasurable is
not a gate. Other cells (W2–W5, plain-h1) are published but not gating.

## 3. Non-goals and anti-goals

**Non-goals (not now):**

- HTTP/3 / QUIC.
- Caching, compression, rewrite engines, a scripting language.
- NGINX config-format compatibility.
- TLS to the upstream, HTTP/2 to the upstream. Upstream is plaintext HTTP/1.1
  keepalive, which matches how the NGINX baseline proxies (`proxy_pass http://`).
- Beating NGINX on memory. Memory is not sacrificed deliberately as it was in
  Go (no GC to feed), but it is not a win axis either.
- Performance on macOS. It must build and run there for development only.
- The extra features in §10 — they come **after** Gate 1.

**Anti-goals (would make this a failure even if the number looks good):**

- **A win produced by an unfair baseline.** Mis-tuned NGINX, different cipher
  suites, different cert key types, different core counts, NGINX spilling to
  disk. The Go project already found and fixed two such defects
  (`railgun-go/bench/nginx/PARITY.md`); that discipline continues.
- **A win produced by skipping security work NGINX does.** Every request
  smuggling defense, limit and timeout in §8 is in place before any benchmark
  run counts.
- **Claims that do not survive a reader re-running the benchmark.** Configs,
  scripts and raw results are published.

## 4. Constraints

- **Linux x86_64 and ARM64**, kernel **6.1+** (io_uring multishot recv,
  provided buffer rings and `SEND_ZC` all need ≥ 6.0). The benchmark rig runs
  kernel 6.x; kTLS work in §6 needs 6.6+ (6.12+ is the tested minimum of the
  `ktls-core` crate).
- **Rust stable**, edition 2024. No nightly.
- **Benchmark rig is one 8-core laptop under native Linux** (§7.0).
- **Must run where io_uring is blocked.** Docker's default seccomp profile
  blocks `io_uring_*` syscalls (moby#46762, moby#47532), and some Kubernetes
  runtime profiles do too. For purpose 2 (people deploying it), Railgun must
  still start and serve in those environments, slower, via an epoll fallback,
  and say at startup which backend it got.
- **The benchmark harness already exists** in `railgun-go/bench` (Go, talks to
  the proxy over the network). It is reused and extended, not rewritten (§7).
- Repo: local path `/Users/notyaniv/Desktop/railgun/railgun`, GitHub
  `NotYaniV/RailGun`, pushed through the `github-personal` SSH alias as
  NotYaniV. Commit messages carry no Claude co-author trailer.
- License: MIT (already in the repo, user's choice).

### 4.1 Small instances are a first-class target

Many real deployments are a 2-vCPU, 1–2 GB burstable instance (AWS `t4g.micro`
has 2 vCPU Graviton ARM64 and 1 GB RAM). Railgun must be fast there, not only on
big boxes:

- **ARM64 is a first-class build**, built and tested in CI, not an
  afterthought. aws-lc-rs has optimized ARM64 crypto.
- **Core count comes from what the process may actually use:** CPU affinity
  mask and cgroup `cpu.max` quota, not the host's core count. A container
  limited to 2 CPUs on a 64-core host runs 2 workers, not 64.
- **Memory budget:** idle RSS target ≤ 32 MB with 2 workers; per-connection
  memory documented and bounded (buffers drawn from per-core pools sized by
  config, not grown on demand). io_uring rings and registered buffer rings are
  sized so 2 workers fit comfortably in 1 GB alongside the OS.
- **The control thread is not pinned** and is idle except at reload/scrape, so
  on 2 cores it does not steal a worker's core in practice.
- **Burstable CPU is not a benchmark platform.** `t4g` CPU credits make
  results depend on credit balance. The 2-core case is measured on the rig by
  pinning both proxies to 2 cores. A real ARM64 number needs non-burstable ARM
  hardware (e.g. the Linux server the user is sourcing, or a `c7g`-class
  instance) and is published as a separate result.

## 5. Approaches considered

The decision is how work is laid out across CPU cores. TLS library and the
rest follow from it.

**A. Thread-per-core with io_uring — CHOSEN.** One OS thread pinned per core.
Each core owns its own `SO_REUSEPORT` listener, its own io_uring instance, its
own TLS session state, its own upstream connection pool and its own metrics.
Nothing on the request path is shared between cores.
*Trade-off:* fewest syscalls and no cross-core contention, so it is the most
likely route to a large win. But there is no work-stealing: if the kernel's
4-tuple hash puts the heavy connections on one core, that core stays
overloaded — the same weakness NGINX has.

**B. tokio multi-threaded work-stealing (the Pingora route).** Built on the
mature hyper/h2/tokio-rustls stack. *Rejected:* epoll-based, so it starts at
roughly NGINX parity on syscalls per request, and it is essentially Cloudflare's
Pingora, so a win would be a weaker story than A's and a big margin is unlikely.

**C. A plus cross-core work handoff.** A hot core hands new connections to idle
cores (`IORING_OP_MSG_RING` fd passing, or an eBPF `SO_REUSEPORT` program that
steers by core load). *Deferred, not rejected:* it fixes A's skew weakness and
is novel research, but it is the most complex. It is built only if the
CPU-skewed workload (W2) shows A suffering from imbalance (§6, experiment X7).

**Why A was picked:** it targets the largest possible margin first and keeps C
available as a measured follow-up and a second write-up.

## 6. Architecture

### 6.1 Process and core model

```
                         :443 / :80
                              │
               kernel SO_REUSEPORT 4-tuple hash
        ┌──────────────┬──────┴───────┬──────────────┐
        ▼              ▼              ▼              ▼
   ┌─────────┐    ┌─────────┐    ┌─────────┐    ┌─────────┐
   │ core 0  │    │ core 1  │    │ core 2  │    │ core 3  │
   │ thread  │    │ thread  │    │ thread  │    │ thread  │
   │ io_uring│    │ io_uring│    │ io_uring│    │ io_uring│
   │ TLS     │    │ TLS     │    │ TLS     │    │ TLS     │
   │ pool    │    │ pool    │    │ pool    │    │ pool    │
   │ metrics │    │ metrics │    │ metrics │    │ metrics │
   └────┬────┘    └────┬────┘    └────┬────┘    └────┬────┘
        └──────────────┴──────┬───────┴──────────────┘
                              ▼
                     upstream origin(s)

   + one control thread (not on the request path):
     config load/reload, admin + /metrics endpoint, signal handling
```

- One process. N worker threads, N = number of cores in the configured core
  set, each pinned with `sched_setaffinity`.
- The control thread never touches a request. It builds config snapshots and
  merges metrics at scrape time.

### 6.2 Runtime: compio, behind a measured escape hatch

**compio** is the runtime for workers (thread-per-core, io_uring, with a
`polling`/epoll fallback built in — which satisfies the "must run where
io_uring is blocked" constraint at no extra cost). Chosen over monoio and
glommio on maintenance: Apache Iggy evaluated all three in 2026, found monoio's
io_uring coverage lagging and its maintenance slowing, and chose compio, whose
driver is also usable separately from its executor.

The escape hatch: if profiling shows the runtime's per-operation overhead is a
meaningful share of request cost, the hottest path (accept → recv → send on a
connection) is moved onto a hand-written loop over compio's driver or the raw
`io-uring` crate, using the features in §6.7. This is gated on measurement,
not done up front — the same discipline as the Go spec's E1.

Startup prints the backend actually obtained (`io_uring` with its feature
list, or `epoll fallback`) and benchmark runs refuse to start on the fallback.

### 6.3 Connection lifecycle

Per connection, on its owning core, as straight-line async code:

1. Accept (multishot accept where available).
2. If on the TLS port: TLS handshake with rustls; ALPN selects `h2` or
   `http/1.1`.
3. HTTP/1.1: loop — read request head, route, take an upstream connection from
   this core's pool, write request, relay body and response, return upstream
   connection to pool, repeat while keepalive.
4. HTTP/2: one connection task; each stream proxies to an upstream HTTP/1.1
   connection from this core's pool.

A connection never leaves its core (until and unless C/X7 is built).

### 6.4 HTTP/1.1

- **Parsing: `httparse`** (SIMD, zero-allocation, the parser under hyper —
  heavily fuzzed and audited), wrapped in Railgun's own framing layer.
- **The framing layer is ported from `railgun-go/internal/httpx`** and keeps
  every defense the Go version learned the hard way: reject simultaneous
  `Content-Length` and `Transfer-Encoding`; reject duplicate/conflicting
  `Content-Length`; reject obs-fold, bare CR, non-token header names; strip
  hop-by-hop headers including every header named in `Connection` (Go bug 10);
  do not pool an upstream connection that sent bytes past its message end (Go
  bug fixed in `0cbdf3d`); 431 on header overflow instead of growing buffers.
- Header storage: fixed-capacity array of borrowed slices into the read buffer,
  no per-request allocation on the hot path.
- Request/response bodies: Content-Length bodies streamed; chunked bodies
  parsed and re-framed.

### 6.5 HTTP/2

- **The `h2` crate** (hyperium) for framing, HPACK and flow control, bridged to
  compio streams through an adapter (the pattern used by `cyper`, a compio-based
  client built on hyper).
- Reason: HTTP/2 implementations are where recent large-scale DoS
  vulnerabilities live (Rapid Reset, CVE-2023-44487; CONTINUATION flood, 2024).
  `h2` has been hardened against those in public. Writing a new HTTP/2 codec for
  speed would trade away exactly that hardening, which the security constraint
  forbids — unless measurement shows `h2` is the bottleneck (experiment X5), in
  which case any replacement must pass the same attack test suite first.
- Limits configured explicitly: max concurrent streams, header list size,
  reset-rate limiting, window sizes.

### 6.6 TLS

- **rustls with the aws-lc-rs crypto provider.** Memory-safe, and as of the
  Rustls project's Q1 2026 benchmarks (rustls 0.23.37 / aws-lc-rs 1.16 vs
  OpenSSL 3.6.1) at or ahead of OpenSSL on throughput and server handshake
  latency. These are the project's own numbers; Railgun's benchmark measures
  this rather than assumes it.
- TLS 1.3 and TLS 1.2 (1.2 for client compatibility; benchmarks use 1.3). No
  renegotiation. Cipher suites restricted to AEADs.
- Session resumption via tickets, with ticket keys **shared across cores and
  rotated** by the control thread (otherwise a resumed connection landing on a
  different core fails resumption — a performance bug, not just a feature gap).
- Certificates: ECDSA P-256 for benchmarks (and the same for NGINX).
- kTLS is an experiment (X4), not the default.

### 6.7 Performance techniques, each one an experiment

Every item below is built as a toggle and kept only if it moves its target
metric by more than the noise floor (kill criteria carried over from the Go
spec §9). Negative results are recorded.

| ID | Technique | Target metric |
|---|---|---|
| X1 | io_uring multishot recv + provided buffer rings (`IORING_REGISTER_PBUF_RING`) vs single-shot | syscalls/request, RPS |
| X2 | Registered (fixed) file descriptors | RPS |
| X3 | `SEND_ZC` zero-copy send for large responses, with a size threshold | cycles/GB on W4 |
| X4 | kTLS after the rustls handshake (`ktls`/`ktls-core` crates), enabling splice/sendfile under TLS. Must handle TLS 1.3 KeyUpdate correctly or not ship (some kTLS stacks cannot honour peer KeyUpdate after attach; that is a correctness hole, not a speed trade) | cycles/GB, RPS on HTTPS W4 |
| X5 | `h2` crate vs a replacement path, only if profiles show `h2` dominating | RPS on HTTPS H2 |
| X6 | Allocator: system vs mimalloc vs jemalloc (rustls recommends jemalloc) | RPS, p99 |
| X7 | Approach C cross-core handoff, only if W2 shows per-core CPU skew hurting p99.9 | p99.9 on W2 |
| X8 | `splice` relay for large plaintext bodies vs userspace copy (Go E2, re-run) | cycles/GB on W4 |
| X9 | `SO_INCOMING_CPU` / reuseport eBPF steering to align NIC RX queue with owning core. Needs a real NIC: deferred until a two-host rig exists (§7.0) | p99, LLC misses |
| X10 | Upstream pool: per-core only vs per-core + shared overflow (Go E1 variant C; NGINX's known fragmentation) | upstream dials/sec, p99 |

### 6.8 Upstream pool and load balancing

- Per-core pool of idle keepalive connections per upstream member. No locks.
- Passive health: mark a member down on connect failure, exponential backoff.
- Round-robin across members for Gate 1. Smarter balancing is a §10 feature.
- Connections verified at acquire time before reuse (Go E3 result carried over):
  a connection the origin closed while idle is detected and discarded rather
  than failing a request.

### 6.9 Configuration and reload

- Config file format: TOML (my call — readable, native Rust support via
  `serde`; NGINX syntax compatibility is a non-goal).
- Immutable snapshot. The control thread parses and validates a new snapshot,
  then sends it to each core. Each core swaps its local pointer between
  requests; in-flight requests finish on the old snapshot. No cross-core atomic
  refcount traffic on the hot path.
- Reload keeps upstream pools (pruned for upstreams that no longer exist —
  fixing the Go version's unbounded pool-map leak) and keeps listeners open.
- Reload triggered by `SIGHUP` and by an admin endpoint.

### 6.10 Observability

- Per-core counters and fixed-bucket latency histograms, no locks or atomics
  shared between cores; merged by the control thread at scrape.
- Prometheus `/metrics` on a separate admin listener (not the public port).
- Instrumentation is sampled and switchable, and peak-RPS runs are taken with it
  off, as in the Go spec §5.8.

### 6.11 Graceful shutdown

Stop accepting on all cores, drain in-flight requests up to a deadline, close.
Handle `SO_REUSEPORT` queued-SYN loss on listener close as in Go spec §5.7.

## 7. Benchmark methodology

Carried over from the Go spec §4 in spirit: noise floor measured first, results
as deltas over the noise floor, ≥5 runs, fixed-rate load
(coordinated-omission-free), proxies pinned to the same core set, CPU-seconds
per million requests, syscalls per request, LLC miss rate, per-core CPU
distribution.

### 7.0 The rig: one machine, native Linux (user decision, 2026-12-13)

A cloud `.metal` pair is out of budget. The rig is the user's **Windows laptop
(8 cores / 16 threads, 16 GB RAM)**, booted into **native Linux** — dual-boot
or a bootable USB install of Ubuntu 24.04 LTS with a 6.12+ kernel.

- **Not WSL2 for numbers.** WSL2 runs Linux inside a Hyper-V VM with
  virtualized networking and a host scheduler underneath; that adds noise and
  hides the very effects being measured. WSL2 is fine for development and
  correctness tests.
- **Single host, loopback.** Load generator, proxy and origin share the
  machine, each pinned to disjoint physical cores. Starting split (builder may
  tune, but it must be identical for every arm): proxy on 4 physical cores
  (with their SMT siblings), load generator on 3, origin on 1. Gate 1 is
  measured at **4 proxy cores and again at 2** (§2.3, §4.1).
- **Laptop noise controls, all mandatory and recorded per run:** on AC power;
  CPU governor `performance`; turbo boost disabled (fixed frequency), so
  thermal throttling cannot favour whichever arm runs first; CPU frequency and
  temperature sampled during each run, and a run is discarded if frequency
  drops; arm order alternated (the harness already does this).
- **Honest framing in the write-up:** "single-host loopback benchmark, 4 proxy
  cores". Loopback has no NIC, so it measures proxy CPU cost cleanly but says
  nothing about NIC/IRQ behaviour; X9 cannot be run on this rig.
- **Optional later:** a short cloud confirmation run (a few hours, spot
  instances) if budget appears, published as a second result. Not required for
  Gate 1.

This replaces the two-host rig of the Go spec §4.1. The harness's
`--proxy-host` / `--null-url` flags point at `127.0.0.1`; the null arm (load
generator → origin directly) still provides the noise floor.

### 7.1 Reuse

`railgun-go/bench` (runner, stress suite, workloads, NGINX config, report with
mandatory noise floor) drives a proxy over the network, so it benchmarks
Railgun Rust without porting. It gains a `railgun-rs` arm, TLS, and HTTP/2.
Whether the harness stays in the `RailGun-GO` repo or moves to the `railgun`
repo is left to the builder; it must not be duplicated.

### 7.2 Workloads

The Go W1–W4 (small uniform, CPU-skewed, connection churn, large body), each
run in three variants:

- `plain-h1` — plaintext HTTP/1.1 (architecture ceiling)
- `tls-h1` — TLS 1.3, HTTP/1.1 (headline)
- `tls-h2` — TLS 1.3, HTTP/2 (headline)

Plus **W5 — handshake-heavy**: new TLS connection per request, measured both
with and without session resumption. This is the case where TLS cost dominates
and is where NGINX + OpenSSL is strongest; it is published either way.

Load generators: `wrk2` (HTTP/1.1, supports TLS) and `h2load` (HTTP/2 over TLS).
The rig-load x86_64 constraint (wrk2's bundled LuaJIT) still applies.

h2load's rate control does not correct for coordinated omission the way wrk2
does. R0 validates whether h2load at a fixed rate gives CO-free latency (compare
against the origin's own timestamps). If it does not, H2 **latency** cells use a
generator that corrects for it (`oha` with latency correction is the first
candidate; my call), validated the same way, while h2load remains the H2
throughput tool.

R0 also confirms one rig-load host can drive NGINX past saturation on
plain-h1 W1 at the chosen core count. If it cannot, the harness coordinates
multiple load hosts before any number counts.

### 7.3 NGINX fairness

The NGINX arm is tuned to documented best practice before any Railgun number
counts: `worker_processes` = core count, `reuseport`, upstream `keepalive`,
`ssl_session_cache` + tickets, `http2 on`, same cipher suite and ECDSA P-256
cert, buffers sized so no response spills to disk (Go PARITY.md P0 #1),
OpenSSL version recorded.

**NGINX build (my call):** the headline baseline is **latest mainline NGINX
built against the latest OpenSSL release**, not the distro package — the
strongest NGINX a reader could reasonably deploy, so the claim cannot be waved
away as "you beat an old OpenSSL". The distro build may be shown as an extra
column. If Railgun keeps kTLS (X4), NGINX gets kTLS too
(`ssl_conf_command Options KTLS`) and both are re-measured. An NGINX-on-aws-lc
build (isolating architecture from crypto library) is a stretch extra, not the
headline.

**Interrupt layout:** both arms always run on the same NIC IRQ / core layout
(`bench/RUNBOOK.md` §4). X9 is reported as a separate result on its own
layout, with NGINX re-baselined on that same layout; it never changes the
headline layout silently.

A parity review in the style of
`railgun-go/bench/nginx/PARITY.md` is done for the TLS and H2 settings and
committed.

Pingora is added as a third arm after Gate 1 — it is the closest Rust
competitor and readers will ask.

## 8. Security requirements

None of these are optional, and all are in place before benchmark numbers
count.

- `#![forbid(unsafe_code)]` in every crate except one small `sys` module for
  syscalls/socket options; every `unsafe` block there carries a safety comment.
- Request smuggling defenses (§6.4) with a test per defense that fails without
  it.
- Fuzzing (`cargo-fuzz`) of the HTTP/1.1 framing layer and the chunked decoder,
  run in CI for a fixed time budget. The Go fuzzer found six defects; expect the
  same density.
- Limits: header size, header count, request line length, body size (where
  configured), per-connection request count, H2 stream limits (§6.5).
- Timeouts: TLS handshake, request head (slowloris), idle keepalive, upstream
  connect, upstream response. Defaults are conservative and documented.
- The `railgun-go` stress suite's 21 malformed/smuggling requests and hostile
  clients (slowloris, idle, slow reader) must pass against Railgun.
- H2 attack tests: rapid reset, CONTINUATION flood, HPACK bomb, zero-window
  stall.
- Privileges: bind low ports via `CAP_NET_BIND_SERVICE` or socket activation,
  then run unprivileged. No root at steady state.
- Dependency hygiene: `cargo-deny` (advisories, licenses) and `cargo-audit` in
  CI.

## 9. Milestones

| ID | Deliverable | Exit criterion |
|---|---|---|
| R0 | Harness extended: `railgun-rs` arm, TLS + H2 workloads, W5, NGINX TLS/H2 parity review | Reproducible NGINX baseline on all workload variants with published noise floor |
| R1 | Plaintext HTTP/1.1 data plane on compio, all §6.4 defenses, fuzzing, stress suite green | First honest plain-h1 Railgun-vs-NGINX number |
| R2 | TLS (rustls + aws-lc-rs, tickets shared across cores) | First tls-h1 number |
| R3 | HTTP/2 downstream | First tls-h2 number. **Gate 1 checked here** |
| R4 | Experiments run, kept or killed. X1, X2, X6 (cheap) first; others in order of expected gain | Measured best configuration; Gate 1 met or the gap explained |
| R5 | Write-up + public benchmark repo; then launch (LinkedIn, X) | Published, win or lose |
| R6+ | §10 features, one at a time, each without regressing the published numbers | — |

**Build in public (user is job hunting now).** Publishing does not wait for
R5. Each milestone ends with a short public post (LinkedIn, X) carrying
whatever is true at that point, including null and negative results:

- **Day 1:** announce the project — the question, the method (noise floor
  first, fairness rules, falsification), the Go predecessor and its defect
  history, and this design. No performance claims.
- **After R0:** "here is NGINX's baseline and the rig's noise floor".
- **After R1, R2, R3:** each first honest number, win or lose.
- **R4:** one post per experiment that changes a number.
- **R5:** the full write-up.

R1–R3 build plaintext first because it is the engine both TLS paths sit on; no
number is published until R3, so TLS and HTTP/2 are in scope "from the start" in
the sense that the first published result includes them. (My call on ordering.)

## 10. Features after Gate 1

All wanted, none before Gate 1, each must not regress the published numbers:

- Active health checks (NGINX: Plus only)
- Dynamic configuration API without reload (NGINX: Plus only)
- Prometheus metrics and OpenTelemetry tracing built in
- Load balancing: peak-EWMA, power-of-two-choices, outlier ejection
- Retry budgets, circuit breaking, request hedging
- Automatic TLS certificates via ACME
- WASM plugins

Ordering among these is decided after R5, informed by what early adopters ask
for.

## 11. Open risks

1. **TLS compresses the gap.** Crypto cost is similar for both proxies, so the
   headline HTTPS delta will be smaller than plaintext. Mitigation: kTLS (X4),
   resumption, per-core everything. The plaintext number shows the
   architecture regardless.
2. **The rig cannot resolve the effect.** Inherited from the Go spec; the noise
   floor is measured first.
3. **compio maturity.** Younger than tokio. The escape hatch in §6.2 limits the
   blast radius to the hot path.
4. **h2-over-compio adapter overhead.** If the adapter costs more than the
   protocol, X5 is triggered.
5. **Thread-per-core skew.** A has NGINX's weakness; X7 addresses it with
   measurement.
6. **io_uring security history.** io_uring has had kernel CVEs, which is why
   container runtimes block it. Railgun requires a patched 6.1+ kernel for
   io_uring mode and documents the epoll fallback for hardened environments.

## 12. Left to the builder

- Crate layout (workspace vs single crate, module names).
- Exact buffer sizes, pool sizes, timeouts defaults (documented).
- Harness location (§7.1), provided it is not duplicated.
- Adapter details for `h2` over compio.
- Test structure, beyond: one failing-without-fix test per defense, fuzz
  targets for the framing layer, the stress suite, and H2 attack tests.

## Sources consulted

- Apache Iggy, thread-per-core io_uring migration (2026):
  https://iggy.apache.org/blogs/2026/02/27/thread-per-core-io_uring/
- compio: https://docs.rs/crate/compio/latest
- Rustls Q1 2026 performance update:
  https://www.memorysafety.org/blog/26q1-rustls-performance/
- `ktls` crate: https://docs.rs/crate/ktls/latest ; `ktls-core`:
  https://docs.rs/crate/ktls-core/latest ; `tokio-aws-lc` KeyUpdate note:
  https://docs.rs/crate/tokio-aws-lc/latest/source/src/stream.rs
- Docker seccomp (io_uring blocked): https://docs.docker.com/engine/security/seccomp/
  and moby#47532
- cyper (hyper on compio): https://docs.rs/crate/cyper-core/0.5.0/source/src/stream.rs
- NGINX io_uring: event-module and file-AIO patches proposed 2020–2021
  (nginx-devel archive); no evidence found of an upstream merge.
