# R1 — Plaintext HTTP/1.1 Data Plane Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A thread-per-core, io_uring-backed plaintext HTTP/1.1 reverse proxy in Rust that is correct, smuggling-resistant, passes the `railgun-go` stress suite on Linux, and fits a 2-core / 1 GB box.

**Architecture:** Cargo workspace with two crates. `railgun-http` is pure parsing/serialisation over `&[u8]` with no I/O dependency (enforced by having no I/O crates in its `Cargo.toml`). `railgun` is the binary: one pinned OS thread per usable core, each running its own compio runtime (io_uring, automatic epoll fallback), its own `SO_REUSEPORT` listener, its own upstream pool and its own metrics. A control thread handles config reload, signals and the admin endpoint and never touches a request.

**Tech Stack:** Rust stable 1.100 (edition 2024), compio 0.19 (`io-uring` + `polling` features → fusion driver), httparse 1.10, socket2 0.6, rustix (safe syscalls), toml + serde, flume, futures-util. Fuzzing: cargo-fuzz (nightly toolchain, fuzz crate only).

**Spec:** `docs/superpowers/specs/2026-12-13-railgun-design.md` (§4, §4.1, §6.1–6.4, §6.8–6.11, §8). Methodology and defect history: `/Users/notyaniv/Desktop/railgun/railgun-go` (Go predecessor; port behaviour from the files named per task).

## Global Constraints

- Rust stable only for `railgun` and `railgun-http`; `rust-toolchain.toml` pins `1.100`. Nightly only inside `fuzz/`.
- Edition 2024. `#![forbid(unsafe_code)]` in both crates. Syscalls go through `rustix` / `socket2` safe APIs. If a task cannot avoid `unsafe`, stop and raise it — do not add it.
- `railgun-http` dependencies: `httparse` only (dev-deps free). It must never depend on compio, std::net, or any I/O crate.
- Linux x86_64 and aarch64 are the targets; macOS must build and pass the suite minus `#[cfg(target_os = "linux")]` tests.
- Limits (from spec §6.4 and Go `DefaultOptions`): `MAX_HEADERS = 64`; downstream read buffer = upstream read buffer = 16 KiB (head larger → 431, never grow); copy buffer 64 KiB; chunk-size line ≤ 1024 bytes; declared chunk size ≤ 2^40.
- Timeouts (Go `DefaultOptions`): idle keepalive 75 s, request head read 15 s, response write 15 s, upstream operation 30 s, upstream connect 5 s; pool max idle time 30 s; passive-health backoff 50 ms doubling to 5 s.
- Idle RSS ≤ 32 MB with 2 workers (spec §4.1).
- Worker count = min(affinity mask size, ceil(cgroup v2 `cpu.max` quota/period)), overridable with `--workers N`.
- Upstream requests use HTTP/1.1 keepalive and do not forward the client's `Connection` header (matches NGINX baseline `proxy_http_version 1.1; proxy_set_header Connection "";`).
- Commits: NotYaniV identity, plain messages, **no `Co-Authored-By` trailer**. Commit after every task.
- Linux tests run via `make test-linux` (Docker on colima, `--security-opt seccomp=unconfined` so io_uring is available; a second run with the default profile proves the epoll fallback).

## Review Focus

1. **Pipelined requests** — bytes of request N+1 arriving in the same read as request N must be kept and served next, never dropped or merged. Test: `pipelined_requests_are_served_in_order` (Task 9).
2. **Upstream that closes a pooled keepalive connection** between requests — an idempotent request must be retried once on a fresh connection, a POST must not. Test: `keepalive_race_retries_idempotent_only` (Task 10).
3. **Client disconnects mid-response** — upstream connection must be discarded (not pooled) and no task left running. Test: `client_abort_mid_body_discards_upstream` (Task 9).
4. **Origin sends more bytes than its Content-Length** — the overrun must not reach the next client on that pooled connection. Test: `origin_overrun_is_not_pooled` (Task 10).
5. **Container limited to 2 CPUs on a big host** — must start 2 workers, not one per host core. Test: `workers_from_cpu_max_quota` (Task 6).

---

## File Structure

```
Cargo.toml                       workspace
rust-toolchain.toml
Makefile                         build, test, test-linux, fuzz, clippy
deny.toml                        cargo-deny config
crates/railgun-http/
  src/lib.rs                     Span, HeadError, MAX_HEADERS, re-exports
  src/request.rs                 parse_request
  src/response.rs                parse_response, BodyFraming
  src/fields.rs                  header validation shared by request/response
  src/chunked.rs                 ChunkScanner
  src/serialize.rs               append_request_head, append_response_head, append_error_response
crates/railgun/
  src/main.rs                    CLI, startup, worker spawn, control loop
  src/cores.rs                   usable_cpus, parse_cpu_max
  src/config.rs                  Snapshot, from_toml, route lookup, SharedConfig
  src/listener.rs                bind_reuseport
  src/pool.rs                    per-core upstream Pool, passive health
  src/conn.rs                    downstream connection keepalive loop
  src/relay.rs                   body relay by framing, tunnel
  src/metrics.rs                 per-core counters/histogram, Prometheus render
  src/admin.rs                   admin HTTP endpoint on control thread
  tests/common/mod.rs            start_proxy, test origins
  tests/*.rs                     integration tests per task
fuzz/                            cargo-fuzz targets (nightly)
examples/railgun.toml
docker/test-linux.Dockerfile
```

---

### Task 1: Workspace, toolchain, Linux test harness

**Files:**
- Create: `Cargo.toml`, `rust-toolchain.toml`, `Makefile`, `deny.toml`, `crates/railgun-http/{Cargo.toml,src/lib.rs}`, `crates/railgun/{Cargo.toml,src/main.rs}`, `docker/test-linux.Dockerfile`
- Modify: `README.md`, `.gitignore` (keep existing entries; add `fuzz/corpus`, `fuzz/artifacts`)

**Interfaces:**
- Produces: workspace that `cargo test --workspace` builds; `make test-linux` target.

- [ ] **Step 1:** Workspace `Cargo.toml` with members `crates/*`, `resolver = "3"`, shared `[workspace.package] edition = "2024", license = "MIT", rust-version = "1.100"`, release profile `lto = "fat"`, `codegen-units = 1`, `panic = "abort"`.
- [ ] **Step 2:** `railgun` deps: `compio = { version = "0.19", default-features = false, features = ["runtime", "net", "io", "macros", "time", "io-uring", "polling"] }` (both driver features ⇒ compio's fusion driver picks io_uring and falls back to epoll), `railgun-http = { path = "../railgun-http" }`, `httparse`, `socket2 = { version = "0.6", features = ["all"] }`, `rustix = { version = "1", features = ["net", "process", "thread"] }`, `serde = { features = ["derive"] }`, `toml`, `flume`, `futures-util`. Verify the feature names against compio 0.19's `Cargo.toml` before committing.
- [ ] **Step 3:** `main.rs` prints `railgun <version>` and exits; `lib.rs` of `railgun-http` contains `#![forbid(unsafe_code)]` and nothing else yet.
- [ ] **Step 4:** `docker/test-linux.Dockerfile` from `rust:1.100-bookworm`; `make test-linux` runs `cargo test --workspace` in it twice: once with `--security-opt seccomp=unconfined` (io_uring) and once with the default profile (epoll fallback). The guard checks the Docker daemon responds, not just that the binary exists (Go lesson, `railgun-go/Makefile`).
- [ ] **Step 5:** Run `cargo test --workspace` and `make test-linux`. Expected: both pass (0 tests). Run `cargo check --target aarch64-unknown-linux-gnu --workspace`. Expected: success.
- [ ] **Step 6:** README: one paragraph on what Railgun is, link to the spec, build/test commands. Commit `Scaffold workspace, toolchain and Linux test harness`.

### Task 2: Request head parsing with framing defenses

**Files:**
- Create: `crates/railgun-http/src/request.rs`, `crates/railgun-http/src/fields.rs`
- Modify: `crates/railgun-http/src/lib.rs`
- Port behaviour from: `railgun-go/internal/httpx/request.go`, `httpx.go`, `request_test.go`

**Interfaces:**
- Produces (in `lib.rs`):
  - `pub const MAX_HEADERS: usize = 64;`
  - `#[derive(Clone, Copy, Debug, PartialEq, Eq)] pub struct Span { pub start: u32, pub end: u32 }` with `pub fn get<'b>(&self, buf: &'b [u8]) -> &'b [u8]`.
  - `#[derive(Debug, PartialEq, Eq, Clone, Copy)] pub enum HeadError { BadRequestLine, BadStatusLine, BadVersion, BadHeaderName, BadHeaderValue, ObsFold, BareCr, BareLf, TooManyHeaders, HeadTooLarge, BadContentLength, ConflictingContentLength, UnsupportedTransferEncoding, LengthAndTransferEncoding, MissingHost, DuplicateHost, BadChunkSize, ChunkTooLarge, TrailerTooLarge }` with `pub fn status(&self) -> u16` returning the Go statuses: 400 for all request-side errors except `BadVersion`→505, `TooManyHeaders`/`HeadTooLarge`→431, `UnsupportedTransferEncoding`→501, `BadStatusLine`→502.
  - `#[derive(Debug, Clone, Copy, PartialEq, Eq)] pub enum BodyFraming { None, Length(u64), Chunked, UntilClose }`
  - `pub struct Header { pub name: Span, pub value: Span }`
- Produces (in `request.rs`):
  - `pub struct RequestHead { pub method: Span, pub target: Span, pub minor_version: u8, pub headers: [Header; MAX_HEADERS], pub header_count: u8, pub host: Span, pub framing: BodyFraming, pub keep_alive: bool, pub upgrade: bool, pub expect_continue: bool, pub idempotent: bool }` with `pub fn headers(&self) -> &[Header]`, `pub fn host_no_port<'b>(&self, buf: &'b [u8]) -> &'b [u8]`.
  - `pub fn parse_request(buf: &[u8]) -> Result<Option<(usize, RequestHead)>, HeadError>` — `Ok(None)` = incomplete; `usize` = head length in bytes. `Err(HeadTooLarge)` is the caller's job (buffer full and still `None`).

Spans (offsets), not borrowed slices, because compio's owned-buffer I/O moves the buffer into every read: a parsed head must not borrow it across an await.

- [ ] **Step 1: Write failing tests** in `request.rs` `#[cfg(test)]`, porting `TestParseRequestSmuggling` case-by-case plus:
  - `ok_basic_get`: `"GET /a HTTP/1.1\r\nHost: x\r\n\r\n"` → `Ok(Some((len, h)))`, `h.method.get(buf)==b"GET"`, `framing==BodyFraming::None`, `keep_alive`.
  - `incomplete_returns_none`: every strict prefix of a valid head → `Ok(None)`.
  - `too_many_headers_431`: 65 headers → `Err(TooManyHeaders)`, `.status()==431`.
  - `bare_lf_rejected`: `"GET / HTTP/1.1\nHost: x\n\n"` → `Err(BareLf)` (httparse accepts bare LF; our pre-scan must not).
  - `bare_cr_rejected`, `obs_fold_rejected`, `bad_header_name_rejected` (`"Ho st: x"`).
  - `cl_and_te_rejected` → `LengthAndTransferEncoding`; `conflicting_cl_rejected` (`5` and `6`) → `ConflictingContentLength`; `identical_duplicate_cl_accepted` → `Length(5)`; `cl_with_plus_or_comma_list_of_different_values_rejected`.
  - `te_not_exactly_chunked_501` (`gzip, chunked`, `identity`) → `UnsupportedTransferEncoding`.
  - `missing_host_http11_400`, `duplicate_host_400`, `http10_without_host_ok`.
  - `http10_defaults_to_close`, `connection_close_http11`, `connection_keep_alive_http10`.
  - `upgrade_detected` (`Connection: upgrade` + `Upgrade: websocket`), `expect_continue_detected`.
  - `idempotent_methods`: GET/HEAD/PUT/DELETE/OPTIONS/TRACE true; POST/PATCH false.
  - `host_no_port_ipv6`: `Host: [::1]:8080` → `b"[::1]"`; `Host: Example.COM:80` → `b"Example.COM"` (case kept; route lookup lowercases).
- [ ] **Step 2:** `cargo test -p railgun-http`. Expected: compile failure / FAIL.
- [ ] **Step 3:** Implement. Pre-scan the head bytes up to `\r\n\r\n` for bare CR, bare LF and obs-fold (a line starting with SP/HTAB) before calling `httparse::Request::parse` with a `[httparse::EMPTY_HEADER; MAX_HEADERS]` stack array; map `httparse::Error::TooManyHeaders` → `TooManyHeaders`. Convert slices to `Span` by pointer offset from `buf` (safe: `slice.as_ptr() as usize - buf.as_ptr() as usize`). Field-value validation and Content-Length parsing (≤ 18 digits, digits only) live in `fields.rs`, ported from `httpx.go` `checkFieldValue`/`parseContentLength`.
- [ ] **Step 4:** `cargo test -p railgun-http`. Expected: PASS.
- [ ] **Step 5:** Commit `railgun-http: request head parsing with smuggling defenses`.

### Task 3: Response head parsing and framing

**Files:**
- Create: `crates/railgun-http/src/response.rs`
- Port from: `railgun-go/internal/httpx/response.go`

**Interfaces:**
- Consumes: `Span`, `Header`, `HeadError`, `BodyFraming`, `MAX_HEADERS`, `fields.rs` validators (Task 2).
- Produces: `pub struct ResponseHead { pub status: u16, pub minor_version: u8, pub headers: [Header; MAX_HEADERS], pub header_count: u8, pub keep_alive: bool, content_length: Option<u64>, chunked: bool }` with `pub fn headers(&self) -> &[Header]`, `pub fn framing(&self, request_method: &[u8]) -> BodyFraming`, `pub fn informational(&self) -> bool` (100–199); `pub fn parse_response(buf: &[u8]) -> Result<Option<(usize, ResponseHead)>, HeadError>`.

- [ ] **Step 1: Failing tests:** `framing_head_request_is_none`; `framing_204_304_1xx_none`; `framing_content_length`; `framing_chunked`; `framing_no_length_is_until_close`; `response_cl_and_te_rejected`; `bad_status_line_502`; `response_conflicting_cl_rejected`; `informational_100`.
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement with `httparse::Response`, same pre-scan as Task 2.
- [ ] **Step 4:** Run. Expected: PASS.
- [ ] **Step 5:** Commit `railgun-http: response head parsing and body framing`.

### Task 4: Chunked body scanner

**Files:**
- Create: `crates/railgun-http/src/chunked.rs`
- Port from: `railgun-go/internal/httpx/chunked.go` (state machine, limits including the trailer limit value)

**Interfaces:**
- Produces: `#[derive(Default)] pub struct ChunkScanner { .. }` with `pub fn scan(&mut self, input: &[u8]) -> Result<(usize, bool), HeadError>` — returns bytes consumed (all belong to this body and are forwarded verbatim) and whether the terminating chunk + trailers ended; never consumes past the end of the body. `pub fn reset(&mut self)`.

Contract the relay depends on (state it in the doc comment, as Go `c05bd46` did): when `done` is returned, `consumed` is exactly the end of the body; bytes after it belong to the next message.

- [ ] **Step 1: Failing tests:** `single_read_whole_body`; `byte_at_a_time_matches_whole` (feed one byte per call, total consumed == body length, done only at the end); `stops_exactly_at_end_with_pipelined_bytes_after`; `chunk_extensions_allowed`; `chunk_line_over_1024_rejected` → `BadChunkSize`; `chunk_size_over_2_pow_40_rejected` → `ChunkTooLarge`; `trailer_over_limit_rejected`; `non_hex_size_rejected`; `missing_crlf_after_data_rejected`.
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement as an explicit state machine (`Size`, `Data(remaining)`, `DataCrlf`, `Trailer`, `Done`).
- [ ] **Step 4:** Run. Expected: PASS.
- [ ] **Step 5:** Commit `railgun-http: incremental chunked body scanner`.

### Task 5: Head serialisation and fuzz targets

**Files:**
- Create: `crates/railgun-http/src/serialize.rs`, `fuzz/Cargo.toml`, `fuzz/fuzz_targets/{request.rs,response.rs,chunked.rs}`
- Port from: `railgun-go/internal/httpx/serialize.go` (including the comment on which `Connection` header belongs to which hop)

**Interfaces:**
- Consumes: `RequestHead`, `ResponseHead`, `ChunkScanner`.
- Produces:
  - `pub fn append_request_head(dst: &mut Vec<u8>, buf: &[u8], req: &RequestHead)` — request line, all end-to-end headers, exactly one `Content-Length` when framing is `Length`, `Transfer-Encoding: chunked` when chunked, `Connection: keep-alive` for the upstream hop (or `Connection: upgrade` + `Upgrade` when `req.upgrade`).
  - `pub fn append_response_head(dst: &mut Vec<u8>, buf: &[u8], resp: &ResponseHead, close: bool)` — `Connection: close` when `close`.
  - `pub fn append_error_response(dst: &mut Vec<u8>, status: u16)` — minimal body-less response, `Content-Length: 0`, `Connection: close`.
- Hop-by-hop set stripped in both directions: `Connection`, `Keep-Alive`, `Proxy-Connection`, `TE`, `Trailer`, `Transfer-Encoding` (re-emitted from framing), `Upgrade` (re-emitted only for upgrades), plus every header named in any `Connection` value.

- [ ] **Step 1: Failing tests:** `connection_named_headers_stripped` (`Connection: close, X-Secret` → `X-Secret` absent upstream); `single_content_length_forwarded` (identical duplicates collapse to one); `upstream_hop_is_keep_alive`; `round_trip_preserves_method_target_and_end_to_end_headers` (serialise then `parse_request` the output, compare); `error_response_is_closed_and_bodyless`.
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run. Expected: PASS.
- [ ] **Step 5:** Fuzz targets: `request` — `parse_request` never panics; on `Ok(Some)`, serialising and re-parsing yields the same method, target, framing and host. `response` — same for responses with method `GET`. `chunked` — splitting the input at any point and scanning in two calls gives the same `(consumed, done)` totals as one call. Run each with `cargo +nightly fuzz run <target> -- -max_total_time=300`. Expected: no crashes. Every crash found becomes a named unit test in the owning module before its fix.
- [ ] **Step 6:** Commit `railgun-http: head serialisation and fuzz targets`.

### Task 6: Usable cores and config snapshot

**Files:**
- Create: `crates/railgun/src/cores.rs`, `crates/railgun/src/config.rs`, `examples/railgun.toml`

**Interfaces:**
- Produces (`cores.rs`): `pub fn parse_cpu_max(contents: &str) -> Option<usize>` (`"max 100000"` → `None`; `"200000 100000"` → `Some(2)`; `"150000 100000"` → `Some(2)` (ceil)); `pub fn usable_cpus() -> Vec<usize>` — CPU ids from `rustix::thread::sched_getaffinity`, truncated to the cgroup v2 quota read from `/sys/fs/cgroup/cpu.max` when present; non-Linux returns `0..std::thread::available_parallelism()`.
- Produces (`config.rs`):
  - `#[derive(Deserialize)]` TOML schema: `[server] listen = "0.0.0.0:8080"`, `admin = "127.0.0.1:9090"`, optional `workers`; `[[upstream]] name, addrs = ["127.0.0.1:9001"]`; `[[route]] host, upstream`; `[limits]` and `[timeouts]` with the Global Constraints defaults.
  - `pub struct Snapshot { pub generation: u64, .. }` with `pub fn from_toml(text: &str, generation: u64) -> Result<Snapshot, ConfigError>` and `pub fn route(&self, host_no_port: &[u8]) -> Option<UpstreamId>` (ASCII case-insensitive, exact match, no allocation per lookup: hosts stored lowercased, compared with `eq_ignore_ascii_case`).
  - `pub struct UpstreamId(pub u16)`; `pub fn upstream(&self, id: UpstreamId) -> &Upstream` with `pub addrs: Vec<SocketAddr>`.
  - `pub struct SharedConfig { generation: AtomicU64, current: Mutex<Arc<Snapshot>> }` with `pub fn publish(&self, s: Snapshot)` and `pub fn load_if_newer(&self, seen: u64) -> Option<Arc<Snapshot>>` — hot path is one `Relaxed` load of `generation`; the mutex is taken only when it changed. No atomic read-modify-write per request.
- Validation errors: route to unknown upstream, duplicate host, upstream with no addrs, unparsable addr, `workers = 0`.

- [ ] **Step 1: Failing tests:** `workers_from_cpu_max_quota` (the three `parse_cpu_max` cases above); `parses_example_config`; `route_is_case_insensitive_and_exact`; `unknown_upstream_rejected`; `duplicate_host_rejected`; `load_if_newer_returns_none_when_unchanged_and_some_after_publish`.
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement. `examples/railgun.toml` mirrors `railgun-go/examples/routes.json` (`app.test` → `127.0.0.1:9001`).
- [ ] **Step 4:** Run. Expected: PASS.
- [ ] **Step 5:** Commit `railgun: usable-core detection and immutable config snapshots`.

### Task 7: Reuseport listeners and the worker runtime

**Files:**
- Create: `crates/railgun/src/listener.rs`, `crates/railgun/src/worker.rs`, `crates/railgun/tests/common/mod.rs`, `crates/railgun/tests/listener.rs`
- Modify: `crates/railgun/src/main.rs` (make it a thin wrapper over `lib.rs`), create `crates/railgun/src/lib.rs` exporting modules for integration tests

**Interfaces:**
- Consumes: `usable_cpus`, `SharedConfig`, `Snapshot`.
- Produces:
  - `pub fn bind_reuseport(addr: SocketAddr, backlog: i32) -> io::Result<std::net::TcpListener>` (socket2: `SO_REUSEADDR`, `SO_REUSEPORT`, nonblocking, `TCP_NODELAY` inherited where supported).
  - `pub struct WorkerHandle { pub join: JoinHandle<()>, pub shutdown: flume::Sender<()> }`.
  - `pub fn spawn_worker(cpu: usize, listener: std::net::TcpListener, config: Arc<SharedConfig>, metrics: Arc<CoreMetrics>) -> io::Result<WorkerHandle>` — builds a compio runtime with `RuntimeBuilder::new().thread_affinity({cpu})`, converts with `compio::net::TcpListener::from_std`, accept loop selecting between `accept()` and the shutdown receiver, spawns one task per connection calling `conn::serve` (Task 8; until then, write `HTTP/1.1 200` and close).
  - `pub fn driver_name() -> &'static str` returning `"io_uring"` or `"epoll"` from `compio::runtime::Runtime::driver_type()`.
  - Test helper `tests/common/mod.rs`: `pub fn start_proxy(config_toml: &str, workers: usize) -> TestProxy { pub addr: SocketAddr, pub admin: SocketAddr }` (binds port 0, stops on drop) and `pub fn start_origin(handler: fn(&RequestSeen) -> Vec<u8>) -> SocketAddr` (blocking std::net threads; records each raw request it received).
- `CoreMetrics` is completed in Task 11; this task creates `metrics.rs` with `pub struct CoreMetrics { pub accepts: AtomicU64 }` (single-writer increments as in Task 11) so the accept test can read it.

- [ ] **Step 1: Failing tests:** `reuseport_group_binds_same_port` (bind 4 listeners on one port); `#[cfg(target_os = "linux")] every_listener_in_group_accepts` (4 workers, open 200 connections, every worker's accept counter > 0 — port Go `TestServeAcceptsOnEveryListenerInTheGroup`); `driver_is_reported`.
- [ ] **Step 2:** Run (`cargo test -p railgun` and `make test-linux`). Expected: FAIL.
- [ ] **Step 3:** Implement. On non-Linux, log once at startup that `SO_REUSEPORT` does not load-balance on this OS (Go `5013`).
- [ ] **Step 4:** Run both. Expected: PASS on macOS (Linux-only test skipped) and on Linux under both seccomp profiles.
- [ ] **Step 5:** Commit `railgun: reuseport listeners and pinned per-core workers`.

### Task 8: Per-core upstream pool with passive health

**Files:**
- Create: `crates/railgun/src/pool.rs`, `crates/railgun/tests/pool.rs`

**Interfaces:**
- Consumes: `Snapshot::upstream`, `UpstreamId`.
- Produces (single-threaded, `Rc<RefCell<..>>` inside, never `Send`):
  - `pub struct Pool` with `pub fn new(max_idle_per_member: usize, max_idle_time: Duration) -> Pool`.
  - `pub async fn acquire(&self, up: UpstreamId, members: &[SocketAddr]) -> io::Result<Upstream>` — round-robin over members not in backoff; reuse the newest idle connection younger than `max_idle_time`, else connect with the 5 s timeout; on connect failure mark member down with backoff 50 ms ×2 up to 5 s and try the next member.
  - `pub struct Upstream { pub stream: compio::net::TcpStream, pub reused: bool, member: SocketAddr }`.
  - `pub fn release(&self, up: Upstream)` — returns to idle list (cap `max_idle_per_member`, default 512 to match NGINX `keepalive 512`).
  - `pub fn prune(&self, live: &Snapshot)` — drop idle lists for members no longer in config (fixes the Go pool-map leak).

- [ ] **Step 1: Failing tests:** `reuses_released_connection` (origin counts accepted TCP connections: 10 sequential acquire/release → 1); `expired_idle_is_not_reused`; `down_member_is_skipped_until_backoff_expires`; `prune_drops_removed_members`.
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run. Expected: PASS.
- [ ] **Step 5:** Commit `railgun: per-core upstream pool with passive health`.

### Task 9: The HTTP/1.1 exchange loop

**Files:**
- Create: `crates/railgun/src/conn.rs`, `crates/railgun/src/relay.rs`, `crates/railgun/tests/proxy.rs`
- Modify: `crates/railgun/src/worker.rs` (call `conn::serve`)
- Port behaviour and test cases from: `railgun-go/internal/proxy/relay.go`, `proxy_test.go`, `body_test.go`, `chunked_test.go`, `fuzz_findings_test.go`, `serialize_boundary_test.go`

**Interfaces:**
- Consumes: everything in `railgun-http`; `Pool`, `Upstream`; `SharedConfig::load_if_newer`; `CoreMetrics`.
- Produces: `pub async fn serve(stream: compio::net::TcpStream, ctx: Rc<CoreCtx>)` where `pub struct CoreCtx { pub pool: Pool, pub shared: Arc<SharedConfig>, pub snapshot: RefCell<Rc<Arc<Snapshot>>>, pub metrics: Arc<CoreMetrics> }` (limits and timeouts read from the snapshot). Each exchange clones the `Rc` (non-atomic) and holds it for the whole exchange; cloning the `Arc` per request would bounce its refcount cache line between cores, which spec §6.9 forbids. `relay.rs`: `pub async fn relay_body(src, dst, framing: BodyFraming, prefix: &[u8], copy_buf: Vec<u8>) -> Result<RelayOutcome, RelayError>` where `RelayOutcome { pub leftover: Vec<u8> /* bytes after body end */, pub clean: bool }`.

Per exchange: refresh snapshot if `load_if_newer` → read head into the 16 KiB buffer under the 15 s head timeout (75 s idle timeout before the first byte) → on parse error write `append_error_response(err.status())` and close → route (`None` → 502) → acquire upstream → write request head (+ any body bytes already in the buffer) → relay request body (Expect: 100-continue: relay origin's `100` to the client before reading the body) → read response head (skip-forward 1xx other than 101) → write response head → relay response body → keep both connections only if both sides were clean and `keep_alive` on both; otherwise close/discard. Bytes after the request head are the next pipelined request.

- [ ] **Step 1: Failing tests** (integration, via `start_proxy` + `start_origin`): `basic_get`; `keepalive_reuses_upstream`; `body_sizes_0_1_1k_64k_1m_exact` (bytes verified); `chunked_response_relayed`; `chunked_request_body_across_many_reads`; `request_body_content_length`; `head_has_no_body`; `bodyless_statuses_204_304`; `unknown_host_502`; `smuggling_requests_rejected_400` (CL+TE, conflicting CL, obs-fold, bare LF); `oversized_head_431`; `pipelined_requests_are_served_in_order`; `expect_100_continue_relayed_before_body`; `truncated_upstream_body_closes_client`; `until_close_response_ends_for_client`; `client_abort_mid_body_discards_upstream`; `connection_named_headers_not_forwarded` (origin's recorded request lacks them); `concurrent_200_clients`.
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement. Use compio owned buffers (`buf.slice(filled..)` for appending reads). Write with `write_all`. No allocation per request on the hot path: buffers live in the connection task and are reused across the keepalive loop.
- [ ] **Step 4:** Run `cargo test -p railgun` and `make test-linux`. Expected: PASS.
- [ ] **Step 5:** Commit `railgun: HTTP/1.1 exchange loop and body relay`.

### Task 10: Upstream retry, overrun handling, upgrades

**Files:**
- Modify: `crates/railgun/src/conn.rs`, `crates/railgun/src/relay.rs`
- Create: `crates/railgun/tests/upstream_edge.rs`
- Port from: `railgun-go/internal/proxy/retry_test.go`, `framing_test.go`, `tunnel_test.go`, `attribution_test.go`

**Interfaces:**
- Consumes: Task 9 `serve`, `relay_body`, `Upstream::reused`.
- Produces: `pub async fn tunnel(a: TcpStream, b: TcpStream, a_prefix: Vec<u8>, b_prefix: Vec<u8>)` in `relay.rs` — bidirectional copy until either side closes, then closes both.

- [ ] **Step 1: Failing tests:** `keepalive_race_retries_idempotent_only` (origin closes idle pooled conn; next GET succeeds via one retry on a fresh connection, a POST in the same situation gets 502 and the origin saw it at most once); `retry_only_if_no_response_byte_seen`; `origin_overrun_is_not_pooled` (origin sends CL 5 then 10 bytes; next client on that upstream does not see the extra 5); `client_fault_not_blamed_on_upstream` (client truncation does not mark the member down); `websocket_upgrade_tunnels_both_directions`; `tunnel_releases_when_origin_closes_first`.
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement. Retry condition: `upstream.reused && no response byte read && req.idempotent`, at most once. After a response body, any extra byte already read from the upstream means overrun → discard. Pooled-connection verification at acquire time (Go E3) is **not** built: retry covers the race without a syscall per request; spec §6.8 is amended accordingly in this commit.
- [ ] **Step 4:** Run. Expected: PASS.
- [ ] **Step 5:** Commit `railgun: idempotent retry, overrun discard and upgrade tunnels`.

### Task 11: Metrics and admin endpoint

**Files:**
- Create: `crates/railgun/src/admin.rs`, `crates/railgun/tests/admin.rs`
- Modify: `crates/railgun/src/metrics.rs` (replace placeholder), `crates/railgun/src/conn.rs` (record)

**Interfaces:**
- Produces:
  - `#[repr(align(128))] pub struct CoreMetrics { accepts, requests, responses_2xx/3xx/4xx/5xx, upstream_connects, upstream_errors, bytes_in, bytes_out, latency_buckets: [AtomicU64; 32] }` — single writer (owning core) using `store(load(Relaxed) + n, Relaxed)` (no locked RMW); read by the control thread.
  - `pub fn render_prometheus(cores: &[Arc<CoreMetrics>], out: &mut String)` — summed counters plus a `per_core` label on `railgun_requests_total`.
  - Sampling: `--instrument` (default on) and `--sample-rate N` (record latency for 1 in N requests; default 64). Counters are always on; only timestamps are sampled.
  - `pub fn serve_admin(addr: SocketAddr, cores: Vec<Arc<CoreMetrics>>, reload: flume::Sender<()>) -> io::Result<JoinHandle<()>>` — blocking std::net, control-thread side: `GET /metrics`, `POST /reload`, `GET /healthz`.

- [ ] **Step 1: Failing tests:** `requests_reach_counters` (100 requests → `railgun_requests_total` 100); `sampling_rate_is_approximately_honoured` (rate 10, 1000 requests → 100 ± 30 latency samples); `instrument_off_records_no_latency`; `per_core_label_present`.
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run. Expected: PASS.
- [ ] **Step 5:** Commit `railgun: per-core metrics and admin endpoint`.

### Task 12: Binary wiring, reload, graceful shutdown

**Files:**
- Modify: `crates/railgun/src/main.rs`
- Create: `crates/railgun/tests/lifecycle.rs`

**Interfaces:**
- Consumes: all previous tasks.
- Produces: CLI `railgun --config <path> [--workers N] [--require-io-uring] [--instrument=bool] [--sample-rate N]`. Startup line: version, worker count and CPU ids, driver (`io_uring` / `epoll`), instrumentation on/off and sample rate. `--require-io-uring` exits non-zero on epoll (benchmarks use it).
- Signals via the `signal-hook` crate (`Signals` iterator on the control thread; add the dependency in this task): `SIGHUP` → re-read config file, validate, `SharedConfig::publish`; invalid config logs the error and keeps the old snapshot. `SIGTERM`/`SIGINT` → send shutdown to every worker; each worker stops calling `accept`, drains already-queued connections with nonblocking accepts until `EAGAIN`, then closes its listener; in-flight connections finish their current exchange and close; process exits when all workers join or after a 30 s deadline.
- Workers prune their pools on each new snapshot (`Pool::prune`).

- [ ] **Step 1: Failing tests** (spawn the built binary): `reload_swaps_routes_without_dropping_inflight` (port Go `TestConfigSwapDoesNotDisturbAnInFlightExchange`); `reload_keeps_upstream_pool` (origin connection count unchanged across reload); `invalid_reload_keeps_old_config`; `sigterm_drains_inflight_then_exits` (a slow in-flight response completes; exit code 0); `startup_line_reports_driver_and_workers`; `two_workers_idle_rss_under_32mb` (`#[cfg(target_os = "linux")]`, read `VmRSS` from `/proc/<pid>/status`).
- [ ] **Step 2:** Run. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run `cargo test --workspace` and `make test-linux`. Expected: PASS under both seccomp profiles.
- [ ] **Step 5:** Commit `railgun: binary wiring, hot reload and graceful shutdown`.

### Task 13: Stress suite, hostile clients, R1 exit check

**Files:**
- Create: `docs/results/r1-stress-linux.json`, `docs/results/README.md`, `scripts/stress.sh`

**Interfaces:**
- Consumes: the `railgun` binary; `railgun-go`'s `bin/stress` and `bin/origin` (built from `/Users/notyaniv/Desktop/railgun/railgun-go` with `make build`; not modified, not copied).

- [ ] **Step 1:** `scripts/stress.sh` builds `railgun --release`, starts `railgun-go/bin/origin -addr 127.0.0.1:9001`, starts Railgun with `examples/railgun.toml` and `--workers 2`, then runs `railgun-go/bin/stress -proxy 127.0.0.1:8080 -admin 127.0.0.1:9090 -pid <pid> -out docs/results/r1-stress-linux.json` inside the Linux container (io_uring profile).
- [ ] **Step 2:** Run it. Expected on first run: failures are likely. Each failing objective check (framing, errors, leaks, starvation, the 21 malformed/smuggling requests, slowloris/idle/slow-reader) becomes a named failing integration test in the owning task's test file, then is fixed. Note: the stress suite may expect Go-specific admin metric names; where a check fails only because of a metric name, map it in `scripts/stress.sh` rather than renaming Railgun's metrics, and record that in `docs/results/README.md`.
- [ ] **Step 3:** Re-run until the stress suite exits 0. Also run it with `--workers 4`.
- [ ] **Step 4:** `docs/results/README.md`: what was run, kernel, driver, worker count, pass/fail per section, and the statement that no performance comparison with NGINX has been made yet (that is R0/rig work).
- [ ] **Step 5:** Commit `R1: stress suite green on Linux`.

---

## Out of scope for this plan (later plans)

- R0 harness extension (TLS/H2 workloads, rate sweep, `railgun-rs` arm). **Blocker to resolve with the user first:** the harness lives in `NotYaniV/RailGun-GO`, and commits are currently authorised only in `NotYaniV/RailGun`.
- TLS (R2), HTTP/2 (R3), experiments X1–X10 (R4).
