#!/usr/bin/env bash
# Railgun vs tuned mainline NGINX on one Linux machine or VM (4+ CPUs), each
# proxy pinned to the same core. A development gauge for one change at a time,
# not the publishable rig: load generator, origin and proxy share the host.
#
#   scripts/vs-nginx.sh                          # peak: W1 keepalive, W3 churn, W4 1 MiB
#   WORKLOADS=W1 RATES=50000 scripts/vs-nginx.sh # latency at a fixed rate
#   WORKLOADS=T1,T3,T4 scripts/vs-nginx.sh       # the same over TLS 1.3 (T3: a handshake each)
#   WORKLOADS=T1h2,T4h2 scripts/vs-nginx.sh      # HTTP/2 over TLS 1.3, 16 streams a connection
#   BASE=main scripts/vs-nginx.sh                # adds a `base` arm built from a git ref
#   PROFILE=railgun:W3 scripts/vs-nginx.sh       # syscall counts and a perf profile
#
# Also: ARMS, REPS, DUR, TOP, PROXY_CPUS, ORIGIN_CPUS, LOAD_CPUS.
#
# Read a peak rps only if the proxy core is ~100% busy; otherwise the load
# generator or origin was the limit and cpu/req is the number to compare.
set -euo pipefail
cd "$(dirname "$0")/.."

docker info >/dev/null 2>&1 || { echo "docker daemon not responding (start colima)"; exit 1; }
case "$(docker info --format '{{.Architecture}}')" in
    aarch64|arm64) goarch=arm64 ;;
    *) goarch=amd64 ;;
esac
(cd bench && GOOS=linux GOARCH=$goarch CGO_ENABLED=0 go build -o bin/linux/origin ./cmd/origin)
docker build -q -t railgun-test-linux -f docker/test-linux.Dockerfile docker >/dev/null
docker build -q -t railgun-vs-nginx -f docker/vs-nginx.Dockerfile docker >/dev/null

build() { # <target dir>, with the source as a tar on stdin
    docker run --rm -i -v railgun-cargo:/usr/local/cargo/registry -v railgun-target:/target \
        -e CARGO_TARGET_DIR="$1" -e CARGO_PROFILE_RELEASE_DEBUG=line-tables-only \
        railgun-test-linux sh -c 'mkdir -p /build && cd /build && tar xm && cargo build --release -q -p railgun'
}
COPYFILE_DISABLE=1 tar c --no-xattrs Cargo.toml Cargo.lock crates | build /target
if [ -n "${BASE:-}" ]; then
    git archive "$BASE" Cargo.toml Cargo.lock crates | build /target/base
    ARMS=${ARMS:-nginx,base,railgun}
fi

exec docker run --rm -i --privileged --ulimit nofile=200000:200000 \
    -e ARMS="${ARMS:-nginx,railgun}" $(for v in REPS DUR RATES WORKLOADS PROFILE TOP \
        PROXY_CPUS ORIGIN_CPUS LOAD_CPUS; do [ -n "${!v:-}" ] && printf -- '-e %s ' "$v"; done; true) \
    -v "$PWD":/src:ro -v railgun-target:/target:ro \
    railgun-vs-nginx python3 /src/scripts/vs-nginx.py
