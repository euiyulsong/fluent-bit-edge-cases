#!/usr/bin/env python3
"""Ablation over Fluent Bit buffer/retry/guardrail combinations under a traffic peak.

Factors (2 x 2 x 2 = 8 combinations):
  storage   : memory | filesystem
  retry     : 3 | no_limits
  guardrail : on | off
      memory     on  -> mem_buf_limit 50M   (input pauses when over the limit)
      filesystem on  -> storage.total_limit_size 100M (oldest chunks dropped when over)

Per-combination writer schedule, total 37.5 s, 8 combinations = 300 s (5 min) of traffic:
  0-4 s    baseline 5,000 lines/s
  4-24 s   PEAK 40,000 lines/s, sink answers 503 for the whole peak
  24-37.5s recovery 5,000 lines/s, sink back to 200
Startup, drain and teardown are not counted in the 300 s budget and are reported separately.

Output: results/ablation.json and results/ablation.md
"""
import argparse
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from edge_cases import at_snap, at_status, run_variant  # noqa: E402

SCHEDULE = [(5000, 4), (40000, 20), (5000, 13.5)]
assert sum(s for _, s in SCHEDULE) == 37.5
EVENTS = [(4, at_status(503)), (22, at_snap("during_peak")), (24, at_status(200))]


def combos():
    out = []
    for storage in ("memory", "filesystem"):
        for retry in ("3", "no_limits"):
            for guard in ("off", "on"):
                kw = dict(storage=storage, retry=retry, db=True)
                if guard == "on":
                    if storage == "memory":
                        kw["mem_buf"] = "50M"
                    else:
                        kw["total_limit"] = "100M"
                label = f"{storage}|retry={retry}|guard={guard}"
                out.append((label, kw))
    return out


def md_table(rows):
    head = ("| 순위 | 조합 | 유실 | 중복 | lag p99(s) | lag max(s) | paused/overlimit 로그 | "
            "dropped 지표 | 피크 중 storage 지표 |\n"
            "|---|---|---:|---:|---:|---:|---:|---:|---|\n")
    lines = []
    for i, r in enumerate(rows, 1):
        hits = r["fb_log_hits"]
        pause = hits.get("paused", 0) + hits.get("overlimit", 0)
        final = r["final_metrics"]
        dropped = final.get('fluentbit_output_dropped_records_total{name="http.0"}', 0)
        peak = r["snapshots"].get("during_peak", {})
        mem = peak.get('fluentbit_input_storage_memory_bytes{name="tail.0"}')
        fs = peak.get("fluentbit_storage_fs_chunks")
        storage_txt = (f"mem {mem/1e6:.1f}MB" if mem is not None else "") + \
                      (f", fs chunks {int(fs)}" if fs is not None else "")
        label = r["label"].replace("|", "\\|")
        lines.append(f"| {i} | {label} | {r['loss']:,} | {r['dups']:,} | "
                     f"{r['lag_p99_s']} | {r['lag_max_s']} | {pause} | {int(dropped):,} | "
                     f"{storage_txt} |")
    return head + "\n".join(lines) + "\n"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-dir", required=True)
    ap.add_argument("--resume", action="store_true",
                    help="keep combinations already in ablation.json and run only the missing ones")
    a = ap.parse_args()
    os.makedirs(a.out_dir, exist_ok=True)
    results = []
    json_path = os.path.join(a.out_dir, "ablation.json")
    if a.resume and os.path.exists(json_path):
        with open(json_path) as f:
            results = json.load(f)
    done = {r["label"] for r in results}
    t_all = time.time()
    for label, kw in combos():
        if label in done:
            print(f"-- skip (already done) {label}", flush=True)
            continue
        print(f"== {label}", flush=True)
        r = run_variant("ABL", label, kw, schedule=SCHEDULE, events=EVENTS,
                        key="unique", drain_timeout=120, note="peak 40k/s with 20 s sink outage")
        r["label"] = label
        results.append(r)
        with open(os.path.join(a.out_dir, "ablation.json"), "w") as f:
            json.dump(results, f, indent=2, default=str)
    traffic_s = sum(s for _, s in SCHEDULE) * len(results)
    # Keep the table in the order combos() defines, after resume merges.
    order = {label: i for i, (label, _) in enumerate(combos())}
    results.sort(key=lambda r: order.get(r["label"], len(order)))
    # Rank: least loss first, then lowest lag p99, then fewest duplicates.
    ranked = sorted(results, key=lambda r: (r["loss"], r["lag_p99_s"] or 0, r["dups"]))
    with open(os.path.join(a.out_dir, "ablation.md"), "w") as f:
        f.write(f"# Ablation 결과 (트래픽 합계 {traffic_s:.1f}s, 조합 {len(results)}개)\n\n")
        f.write(md_table(ranked))
    print(f"traffic total={traffic_s}s wall={round(time.time()-t_all)}s")
    print(md_table(ranked))


if __name__ == "__main__":
    main()
