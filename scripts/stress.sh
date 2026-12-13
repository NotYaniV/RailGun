#!/usr/bin/env bash
# R1 stress suite: Railgun under the Go stress tool (bench/cmd/stress), on
# Linux with io_uring, inside the test container. Correctness under hostile
# clients, not a benchmark: no NGINX comparison is made here.
#
#   scripts/stress.sh                 # 2 workers, every scenario
#   WORKERS=4 scripts/stress.sh       # 4 workers
#   scripts/stress.sh -quick -only malformed,abort   # extra flags go to stress
#
# Results: bench/results/r1-stress-linux-w<WORKERS>.json (gitignored).
set -euo pipefail
cd "$(dirname "$0")/.."
WORKERS=${WORKERS:-2}
IMAGE=railgun-test-linux

if [ "${1:-}" != "--inside" ]; then
    docker info >/dev/null 2>&1 || { echo "docker daemon not responding (start colima)"; exit 1; }
    case "$(docker info --format '{{.Architecture}}')" in
        aarch64|arm64) goarch=arm64 ;;
        *) goarch=amd64 ;;
    esac
    # The Go tools are cross-built on the host; the container has no Go.
    (cd bench && for t in stress origin; do
        GOOS=linux GOARCH=$goarch CGO_ENABLED=0 go build -o "bin/linux/$t" "./cmd/$t"
    done)
    mkdir -p bench/results
    docker build -q -t $IMAGE -f docker/test-linux.Dockerfile docker >/dev/null
    exec docker run --rm --security-opt seccomp=unconfined -e WORKERS \
        -v "$PWD":/src -v railgun-cargo:/usr/local/cargo/registry -v railgun-target:/target \
        $IMAGE /src/scripts/stress.sh --inside "$@"
fi
shift

cargo build --release -q -p railgun
bench/bin/linux/origin -addr 127.0.0.1:9001 >/tmp/origin.log 2>&1 &
ORIGIN=$!
for _ in $(seq 100); do
    grep -q "origin listening" /tmp/origin.log && break
    sleep 0.1
done
/target/release/railgun --config examples/railgun.toml --workers "$WORKERS" --require-io-uring \
    2>/tmp/railgun.log &
RG=$!
trap 'kill $RG $ORIGIN 2>/dev/null || true' EXIT

for _ in $(seq 100); do
    grep -q "^railgun " /tmp/railgun.log && break
    kill -0 $RG 2>/dev/null || { cat /tmp/railgun.log; exit 1; }
    sleep 0.1
done
echo "kernel: $(uname -sr)"
head -1 /tmp/railgun.log

status=0
bench/bin/linux/stress -proxy 127.0.0.1:8080 -admin 127.0.0.1:9090 -pid $RG \
    -out "bench/results/r1-stress-linux-w$WORKERS.json" "$@" || status=$?
echo "--- railgun counters after the run"
curl -s 127.0.0.1:9090/metrics | grep -v '^#' | grep -v _bucket || true
grep -v '^railgun ' /tmp/railgun.log | sort | uniq -c | head -20 || true

# A clean drain is part of the check: SIGTERM must exit 0.
kill -TERM $RG
wait $RG || { echo "railgun exited $? on SIGTERM"; status=1; }
trap - EXIT
kill $ORIGIN 2>/dev/null || true
exit $status
