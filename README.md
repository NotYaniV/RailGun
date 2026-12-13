# RailGun

A thread-per-core, io_uring-based HTTP reverse proxy in Rust, built to
outperform NGINX on requests/sec and tail latency without giving up safety.

Every performance claim is measured against a properly tuned NGINX on the same
hardware, reported over a measured noise floor, and published win or lose. The
Go predecessor, with its benchmark methodology and defect history, is
[RailGun-GO](https://github.com/NotYaniV/RailGun-GO).

## Status

Under construction: plaintext HTTP/1.1 data plane (milestone R1). TLS and
HTTP/2 follow. No performance numbers have been published yet.

## Build and test

```sh
make build        # release build
make test         # cargo test --workspace (macOS or Linux)
make test-linux   # same suite on Linux, with io_uring and with the epoll fallback
```

The benchmark and stress harness lives in [bench/](bench/) (a separate Go module).

## License

MIT
