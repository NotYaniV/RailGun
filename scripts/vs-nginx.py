"""Railgun vs NGINX, run by scripts/vs-nginx.sh inside its container.

Every proxy runs on the same pinned core(s); only the one under test gets
load. Arm order alternates between repeats so drift cannot favour one arm.
"""
import json
import os
import re
import statistics as st
import subprocess as sp
import sys
import time
import urllib.request

ENV = os.environ.get
PROXY, ORIGIN, LOAD = ENV("PROXY_CPUS", "0"), ENV("ORIGIN_CPUS", "1,2"), ENV("LOAD_CPUS", "3")
REPS, DUR = int(ENV("REPS", "5")), int(ENV("DUR", "3"))
RATES = [int(x) for x in ENV("RATES", "").split(",") if x]
ARMS = ENV("ARMS", "nginx,railgun").split(",")
PROFILE = ENV("PROFILE", "")
WORKERS = len(PROXY.split(","))
PORT = {"nginx": 8080, "railgun": 8081, "base": 8082, "null": 9001}
# name: (body bytes, connections, extra wrk flags)
WORKLOADS = {
    "W1": (1024, 64, ""),
    "W3": (1024, 64, "-H 'Connection: close'"),
    "W4": (1048576, 16, ""),
}
SELECTED = ENV("WORKLOADS", "W1,W3,W4").split(",")


def sh(cmd, timeout=DUR + 30):
    return sp.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout)


def spawn(cmd, log):
    return sp.Popen("exec " + cmd, shell=True, stdout=sp.DEVNULL, stderr=open(log, "w")).pid


def start():
    """Start the origin and every arm; returns arm -> pids."""
    spawn(f"taskset -c {ORIGIN} /src/bench/bin/linux/origin -addr 0.0.0.0:9001", "/tmp/origin.log")
    pids = {"null": []}
    for arm in ARMS:
        if arm == "nginx":
            conf = sh(f"sh /src/bench/nginx/render.sh {WORKERS}")
            assert conf.returncode == 0, conf.stderr
            open("/etc/nginx/nginx.conf", "w").write(conf.stdout)
            # nginx daemonizes and keeps its stdio: it must not inherit a pipe.
            spawn(f"taskset -c {PROXY} nginx", "/tmp/nginx.log")
            continue
        toml = open("/src/examples/railgun.toml").read()
        toml = toml.replace("0.0.0.0:8080", f"0.0.0.0:{PORT[arm]}")
        toml = toml.replace("127.0.0.1:9090", f"127.0.0.1:{PORT[arm] + 1000}")
        open(f"/tmp/{arm}.toml", "w").write(toml)
        binary = "/target/release/railgun" if arm == "railgun" else "/target/base/release/railgun"
        pids[arm] = [spawn(f"taskset -c {PROXY} {binary} --config /tmp/{arm}.toml "
                           f"--workers {WORKERS} --require-io-uring", f"/tmp/{arm}.log")]
    time.sleep(1)
    if "nginx" in ARMS:
        pids["nginx"] = [int(p) for p in sh("pgrep -x nginx").stdout.split()]
        assert pids["nginx"], open("/tmp/nginx.log").read()
    return pids


def check():
    for arm in [*ARMS, "null"]:
        for size in (1024, 1048576):
            req = urllib.request.Request(f"http://127.0.0.1:{PORT[arm]}/bytes/{size}",
                                         headers={"Host": "app.test"})
            with urllib.request.urlopen(req) as r:
                assert r.status == 200 and len(r.read()) == size, (arm, size)


def busy():
    """CPU -> busy ticks (USER_HZ), softirq included."""
    out = {}
    for line in open("/proc/stat"):
        if m := re.match(r"cpu(\d+) (.*)", line):
            v = [int(x) for x in m[2].split()]
            out[int(m[1])] = sum(v[:8]) - v[3] - v[4]
    return out


def wrk(arm, wl, secs):
    size, conns, flags = WORKLOADS[wl]
    out = sh(f"taskset -c {LOAD} wrk -t{len(LOAD.split(','))} -c{conns} -d{secs}s "
             f"-H 'Host: app.test' {flags} http://127.0.0.1:{PORT[arm]}/bytes/{size}").stdout
    errs = sum(int(x) for x in re.findall(r"(?:connect|read|write|timeout) (\d+)", out))
    if m := re.search(r"Non-2xx.*: (\d+)", out):
        errs += int(m[1])
    return {"n": int(re.search(r"(\d+) requests in", out)[1]), "err": errs,
            "rps": float(re.search(r"Requests/sec:\s+([\d.]+)", out)[1])}


def oha(arm, wl, rate):
    size, conns, flags = WORKLOADS[wl]
    flags = "--disable-keepalive" if flags else ""
    j = json.loads(sh(f"taskset -c {LOAD} oha --no-tui --output-format json -z {DUR}s -c {conns} "
                      f"-q {rate} --latency-correction {flags} -H 'Host: app.test' "
                      f"http://127.0.0.1:{PORT[arm]}/bytes/{size}").stdout)
    codes, p = j["statusCodeDistribution"], j["latencyPercentiles"]
    ok = codes.get("200", 0)
    # Requests cut off by the end of the run are reported as errors by oha.
    errs = sum(v for k, v in j["errorDistribution"].items() if "deadline" not in k)
    return {"n": ok, "rps": ok / DUR, "err": errs + sum(codes.values()) - ok,
            "p50": p["p50"] * 1e6, "p99": p["p99"] * 1e6, "p999": p["p99.9"] * 1e6}


def measure(arm, wl, rate):
    before = busy()
    r = oha(arm, wl, rate) if rate else wrk(arm, wl, DUR)
    after = busy()
    delta = {c: after[c] - before[c] for c in after}
    r["cpu"] = sum(delta[int(c)] for c in PROXY.split(",")) * 1e4 / max(r["n"], 1)
    r["busy"] = [round(delta[c] / DUR) for c in sorted(delta)]
    return r


def profile(pids):
    """perf for one arm under one workload: PROFILE=<arm>:<workload>."""
    arm, wl = PROFILE.split(":")
    sh("mount -t tracefs t /sys/kernel/tracing")
    plist = ",".join(map(str, pids[arm]))
    load = sp.Popen([sys.executable, "-c", "import subprocess,sys;subprocess.run(sys.argv[1],shell=True)",
                     f"taskset -c {LOAD} wrk -c{WORKLOADS[wl][1]} -t1 -d7s -H 'Host: app.test' "
                     f"{WORKLOADS[wl][2]} http://127.0.0.1:{PORT[arm]}/bytes/{WORKLOADS[wl][0]}"],
                    stdout=sp.PIPE, text=True)
    time.sleep(0.5)
    print(sh(f"perf stat -e 'syscalls:sys_enter_*' -p {plist} -- sleep 2 2>&1 | "
             "awk '$1 != 0 && /sys_enter/'").stdout)
    rec = sh(f"perf record -F 2999 -g -C {PROXY} -o /tmp/perf.data -- sleep 3")
    print(load.communicate()[0])
    assert os.path.exists("/tmp/perf.data"), rec.stderr
    for title, flags in (("by module", "--no-children --sort dso"), ("self", "--no-children --sort sym"),
                         ("inclusive", "--children --sort sym")):
        report = sh(f"perf report -i /tmp/perf.data {flags} -g none --stdio --percent-limit 0.6 "
                    "2>/dev/null | grep -v '^#' | grep .", timeout=120).stdout
        print(f"--- {title}", *report.splitlines()[:int(ENV("TOP", "60"))], sep="\n")


def main():
    pids = start()
    check()
    if PROFILE:
        return profile(pids)
    cells = [(w, r) for w in SELECTED for r in (RATES or [None])]
    for arm in ARMS:
        wrk(arm, "W1", 1)  # warm up, not recorded
    runs = {}
    for i in range(REPS):
        for wl, rate in cells:
            order = ARMS if i % 2 == 0 else ARMS[::-1]
            for arm in [*order, *(["null"] if i == 0 else [])]:
                runs.setdefault((wl, rate, arm), []).append(measure(arm, wl, rate))
    print(f"proxy cpus {PROXY}, origin {ORIGIN}, load {LOAD}; {REPS} x {DUR}s, medians [min-max]")
    for wl, rate in cells:
        for arm in [*ARMS, "null"]:
            v = runs[wl, rate, arm]
            med = lambda k: st.median(r[k] for r in v)
            rng = lambda k: f"[{min(r[k] for r in v):.0f}-{max(r[k] for r in v):.0f}]"
            line = (f"{wl} {rate or 'max':>6} {arm:8} rps {med('rps'):7.0f} {rng('rps'):16} "
                    f"cpu/req {med('cpu'):6.2f}us err {sum(r['err'] for r in v)}")
            if rate:
                line += f"  p50 {med('p50'):.0f} p99 {med('p99'):.0f} {rng('p99')} p99.9 {med('p999'):.0f}us"
            print(line, " busy%", v[-1]["busy"])


main()
