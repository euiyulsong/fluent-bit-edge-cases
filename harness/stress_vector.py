#!/usr/bin/env python3
"""Vector stress run with the same phases as harness/stress.py (20 min, peak included).

Config mirrors the Fluent Bit stress setup:
  file source (read_from beginning, checkpoints in data_dir)
  -> remap (message -> log)
  -> http sink, disk buffer (max 2 GiB), when_full = block (backpressure, no drop)
  -> retries: Vector defaults (not overridden)

--smoke scales every phase to 1/20 (one minute total) for a quick end-to-end check.
"""
import argparse
import json
import os
import subprocess
import sys
import time
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import (  # noqa: E402
    SINK_PORT, Sink, case_dirs, drain, prom_pick, start_writer,
)
from stress import PHASES, du, phase_of  # noqa: E402

IMAGE = "timberio/vector:latest-alpine"
NAME = "vector-stress"
METRICS_PORT = 9598
KEYWORDS = ("discarded", "sent_events_total", "buffer_byte_size", "buffer_events",
            "http_client_responses_total", "errors_total")

VECTOR_TOML = f"""data_dir = "/data/vector"

[sources.app]
type = "file"
include = ["/logs/app.log"]
read_from = "beginning"

[sources.internal]
type = "internal_metrics"

[transforms.norm]
type = "remap"
inputs = ["app"]
source = '''
.log = .message
del(.message)
'''

[sinks.http_out]
type = "http"
inputs = ["norm"]
uri = "http://127.0.0.1:{SINK_PORT}/ingest"
method = "post"
encoding.codec = "json"
framing.method = "newline_delimited"
buffer.type = "disk"
buffer.max_size = 2147483648
buffer.when_full = "block"

[sinks.metrics]
type = "prometheus_exporter"
inputs = ["internal"]
address = "127.0.0.1:{METRICS_PORT}"
"""


def start_vector(case_dir):
    # Vector refuses to start when data_dir is missing.
    os.makedirs(os.path.join(case_dir, "data", "vector"), exist_ok=True)
    subprocess.run(["docker", "rm", "-f", NAME], capture_output=True)
    cmd = ["docker", "run", "-d", "--name", NAME, "--network", "host",
           "--user", f"{os.getuid()}:{os.getgid()}",
           "-v", f"{case_dir}/conf:/etc/vector:ro",
           "-v", f"{case_dir}/logs:/logs",
           "-v", f"{case_dir}/data:/data",
           IMAGE, "--config", "/etc/vector/vector.toml"]
    r = subprocess.run(cmd, capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(r.stderr)
    for _ in range(120):
        try:
            vector_metrics()
            return
        except OSError:
            time.sleep(0.5)
    logs = subprocess.run(["docker", "logs", "--tail", "40", NAME], capture_output=True, text=True)
    raise RuntimeError("vector did not expose metrics; last logs:\n" + logs.stdout + logs.stderr)


def vector_metrics():
    return urllib.request.urlopen(f"http://127.0.0.1:{METRICS_PORT}/metrics",
                                  timeout=3).read().decode()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-dir", required=True)
    ap.add_argument("--smoke", action="store_true")
    a = ap.parse_args()
    os.makedirs(a.out_dir, exist_ok=True)
    scale = 1 / 20 if a.smoke else 1.0
    phases = [(n, r, s * scale) for n, r, s in PHASES]
    budget = sum(s for _, _, s in phases)
    outage_start = sum(s for n, _, s in phases[:2]) * 1.0
    outage_end = outage_start + phases[2][2]

    samples_path = os.path.join(a.out_dir, "vector-samples.jsonl")
    open(samples_path, "w").close()
    base = case_dirs("STRESS-VECTOR", "smoke" if a.smoke else "20min")
    with open(os.path.join(base, "conf", "vector.toml"), "w") as f:
        f.write(VECTOR_TOML)
    log = os.path.join(base, "logs", "app.log")
    sink = Sink(SINK_PORT)
    schedule = [(r, s) for _, r, s in phases]
    events = [(outage_start, lambda: sink.set_status(503)),
              (outage_end, lambda: sink.set_status(200))]
    summary = {"engine": "vector 0.63.0", "smoke": a.smoke, "budget_s": round(budget, 1),
               "phases": [{"name": n, "rate": r, "secs": round(s, 1)} for n, r, s in phases]}
    try:
        start_vector(base)
        t0 = time.time()
        writer = start_writer(log, schedule, pad=150)
        next_sample, last_heavy = 0.0, -999.0
        with open(samples_path, "a") as sf:
            while writer.poll() is None:
                el = time.time() - t0
                while events and el >= events[0][0]:
                    events.pop(0)[1]()
                if el >= next_sample:
                    s = sink.stats()
                    s["t"] = round(el, 1)
                    s["phase"] = phase_of(el) if not a.smoke else None
                    s["sink_status"] = sink.status
                    try:
                        s["vector"] = prom_pick(vector_metrics(), KEYWORDS)
                    except OSError as e:
                        s["vector_error"] = str(e)
                    if el - last_heavy >= 30:
                        s["container"] = subprocess.run(
                            ["docker", "stats", "--no-stream", "--format",
                             "{{.CPUPerc}}|{{.MemUsage}}", NAME],
                            capture_output=True, text=True).stdout.strip()
                        s["disk_buffer_bytes"] = du(os.path.join(base, "data", "vector"))
                        last_heavy = el
                    sf.write(json.dumps(s, default=str) + "\n")
                    sf.flush()
                    next_sample += 10
                time.sleep(0.2)
        written = int(writer.stdout.read().strip())
        summary["writer_wall_s"] = round(time.time() - t0, 1)
        summary["written"] = written
        drain_s = drain(sink, written, timeout=900, quiet=60)
        st = sink.stats()
        summary["sink_final"] = st
        summary["drain_s_outside_budget"] = drain_s
        summary["loss"] = written - st["unique"]
        summary["dups"] = st["dups"]
        summary["loss_pct"] = round(100 * summary["loss"] / max(written, 1), 4)
        summary["dup_pct"] = round(100 * st["dups"] / max(written, 1), 4)
        summary["final_vector_metrics"] = prom_pick(vector_metrics(), KEYWORDS)
        logs = subprocess.run(["docker", "logs", NAME], capture_output=True, text=True)
        text = logs.stdout + logs.stderr
        keep = [ln for ln in text.splitlines()
                if any(k in ln.lower() for k in ("warn", "error", "discard", "retry"))]
        with open(os.path.join(a.out_dir, "vector-warnings.log"), "w") as f:
            f.write("\n".join(keep[:5000]) + "\n")
        summary["warn_lines"] = len(keep)
    finally:
        subprocess.run(["docker", "stop", "-t", "30", NAME], capture_output=True)
        subprocess.run(["docker", "rm", "-f", NAME], capture_output=True)
        sink.close()
    name = "vector-summary-smoke.json" if a.smoke else "vector-summary.json"
    with open(os.path.join(a.out_dir, name), "w") as f:
        json.dump(summary, f, indent=2, default=str)
    print(json.dumps({k: summary.get(k) for k in ("written", "loss", "dups", "loss_pct",
                                                   "dup_pct", "drain_s_outside_budget")},
                     indent=2))


if __name__ == "__main__":
    main()
