#!/usr/bin/env python3
"""20-minute Fluent Bit stress run (peak phases included).

Budget: the writer schedule below sums to exactly 1200 s (20 min). Draining the
pipeline after the writer stops is NOT part of the 20-minute budget and is reported
separately as drain_s.

Phases (writer rate, duration):
  baseline   5,000 lines/s  240 s
  peak      40,000 lines/s  300 s
  outage     5,000 lines/s  180 s   sink answers 503 for the whole phase
  recovery   5,000 lines/s  240 s   sink back to 200 at the start
  peak-2    40,000 lines/s  240 s

Fluent Bit settings are production-style: filesystem buffering, DB offsets,
no_limits retries, bounded disk (storage.total_limit_size 2G), 2 output workers.

Outputs: results/stress-summary.json and results/stress-samples.jsonl
"""
import argparse
import json
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import (  # noqa: E402
    SINK_PORT, Sink, case_dirs, drain, fb_logs, fb_metrics, fb_rm, fb_start, fb_stop,
    prom_pick, start_writer, write_conf,
)

FB = "fb-stress"
PHASES = [("baseline", 5000, 240), ("peak", 40000, 300), ("sink-outage", 5000, 180),
          ("recovery", 5000, 240), ("peak-2", 40000, 240)]
OUTAGE_START = 240 + 300
OUTAGE_END = OUTAGE_START + 180


def phase_of(t):
    edge = 0
    for name, _, secs in PHASES:
        edge += secs
        if t < edge:
            return name
    return "done"


def du(path):
    r = subprocess.run(["du", "-sb", path], capture_output=True, text=True)
    try:
        return int(r.stdout.split()[0])
    except (ValueError, IndexError):
        return None


def docker_stats(name):
    r = subprocess.run(["docker", "stats", "--no-stream", "--format",
                        "{{.CPUPerc}}|{{.MemUsage}}", name], capture_output=True, text=True)
    return r.stdout.strip()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-dir", required=True)
    a = ap.parse_args()
    os.makedirs(a.out_dir, exist_ok=True)
    samples_path = os.path.join(a.out_dir, "stress-samples.jsonl")
    open(samples_path, "w").close()

    base = case_dirs("STRESS", "20min")
    write_conf(base, storage="filesystem", db=True, retry="no_limits", total_limit="2G",
               scheduler_cap=30, workers=2, buffer_max="64k", skip_long=True,
               rotate_wait=5, read_from_head=False)
    log = os.path.join(base, "logs", "app.log")
    sink = Sink(SINK_PORT)
    schedule = [(rate, secs) for _, rate, secs in PHASES]
    budget = sum(secs for _, _, secs in PHASES)
    assert budget == 1200, budget

    summary = {"budget_s": budget, "phases": [{"name": n, "rate": r, "secs": s}
                                              for n, r, s in PHASES]}
    events = [(OUTAGE_START, lambda: sink.set_status(503)),
              (OUTAGE_END, lambda: sink.set_status(200))]
    try:
        fb_start(FB, base)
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
                    s["phase"] = phase_of(el)
                    s["sink_status"] = sink.status
                    try:
                        s["fb"] = prom_pick(fb_metrics())
                    except OSError as e:
                        s["fb_error"] = str(e)
                    if el - last_heavy >= 30:
                        s["fb_container"] = docker_stats(FB)
                        s["storage_bytes"] = du(os.path.join(base, "data", "storage"))
                        last_heavy = el
                    sf.write(json.dumps(s, default=str) + "\n")
                    sf.flush()
                    next_sample += 10
                time.sleep(0.2)
        written = int(writer.stdout.read().strip())
        writer_wall = round(time.time() - t0, 1)
        summary["writer_wall_s"] = writer_wall
        summary["written"] = written

        at_end = sink.stats()
        drain_s = drain(sink, written, timeout=900, quiet=60)
        st = sink.stats()
        summary["sink_at_writer_end"] = at_end
        summary["sink_final"] = st
        summary["drain_s_outside_budget"] = drain_s
        summary["loss"] = written - st["unique"]
        summary["dups"] = st["dups"]
        summary["loss_pct"] = round(100 * summary["loss"] / max(written, 1), 4)
        summary["dup_pct"] = round(100 * st["dups"] / max(written, 1), 4)
        summary["final_fb_metrics"] = prom_pick(fb_metrics())

        fb_stop(FB)
        logs = fb_logs(FB)
        keep = [ln for ln in logs.splitlines()
                if any(k in ln.lower() for k in ("[warn", "[error", "overlimit",
                                                 "paused", "resume", "retry", "dropped"))]
        with open(os.path.join(a.out_dir, "stress-fluent-bit-warnings.log"), "w") as f:
            f.write("\n".join(keep[:5000]) + "\n")
        summary["fb_warn_lines"] = len(keep)
        summary["fb_shutdown_tail"] = logs.splitlines()[-5:]
    finally:
        fb_stop(FB)
        fb_rm(FB)
        sink.close()
    with open(os.path.join(a.out_dir, "stress-summary.json"), "w") as f:
        json.dump(summary, f, indent=2, default=str)
    print(json.dumps({k: summary.get(k) for k in ("written", "loss", "dups", "loss_pct",
                                                   "dup_pct", "drain_s_outside_budget")},
                     indent=2))


if __name__ == "__main__":
    main()
