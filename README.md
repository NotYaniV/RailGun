# RailGun

A thread-per-core, io_uring-based HTTP reverse proxy in Rust, built to
outperform NGINX on requests/sec and tail latency without giving up safety.

Every performance claim is measured against a properly tuned NGINX on the same
hardware, reported over a measured noise floor, and published win or lose. The
Go predecessor, with its benchmark methodology and defect history, is
[RailGun-GO](https://github.com/NotYaniV/RailGun-GO).

## Status

Under construction: HTTP/1.1, plaintext and over TLS, and HTTP/2 over TLS,
proxied to HTTP/1.1 upstreams. No performance numbers have been published yet.

## Build and test

```sh
make build        # release build
make test         # cargo test --workspace (macOS or Linux)
make test-linux   # same suite on Linux, with io_uring and with the epoll fallback
```

The benchmark and stress harness lives in [bench/](bench/) (a separate Go module).

## R1 stress results (correctness, not performance)

`scripts/stress.sh` builds a release binary and runs the stress tool from
`bench/` against it on Linux with io_uring (`--require-io-uring`), then checks
that SIGTERM drains and exits 0. Results are written to `bench/results/`.

Run on 2026-12-13, re-run with 2 workers on 2026-12-17 after the R1 review fixes (same result): Linux 6.8.0 (aarch64, 4-vCPU VM on a laptop), driver
`io_uring`, 2 workers and then 4 workers. Both runs: **47 results, 0 FAIL**,
clean SIGTERM exit.

| Section | Result (2 and 4 workers) |
|---|---|
| malformed: 21 smuggling/malformed requests plus 2 control checks | 23/23 PASS: each rejected (400/431/501/505 or closed), nothing served after it |
| pipeline: bursts of 10 and 100, ordered and verified | PASS |
| mixed: response sizes around the 32 KiB boundary, keepalive | PASS |
| abort: 3000 clients RST mid 1 MiB response | PASS, proxy responsive afterwards |
| slowloris: 500 trickling heads | PASS, all 500 closed by the proxy at `head_ms` |
| idle: 200 silent connections | PASS, all closed |
| slow reader: 100 connections | PASS, other traffic unaffected |
| load steps (sizes, open-loop rate, 30 s soak, churn, 1 to 1024 concurrent) | 17 steps, 0 non-200, 0 errors, 0 short bodies |

Notes:

- The abort scenario's pool-leak check reads `railgun_pool_idle` and
  `railgun_upstream_conns_in_use` gauges from RailGun-GO. Railgun does not
  export them yet, so that sub-check is inert. Process RSS before and after
  the 3000 aborts was 4 MB and 7 MB.
- The first stress run found two bugs, both fixed with regression tests. A
  default container soft limit of 1024 descriptors produced 502s at 1024
  concurrent clients; Railgun now raises its soft `RLIMIT_NOFILE` to the hard
  limit at startup. `head_ms` was enforced per read rather than for the whole
  head; it is now a deadline.

**No performance comparison with NGINX has been made yet.** The stress
numbers come from a shared VM with the load generator, origin and proxy on the
same 4 vCPUs. They are not benchmark results. The NGINX comparison is a
separate harness and rig milestone.

## License

MIT
