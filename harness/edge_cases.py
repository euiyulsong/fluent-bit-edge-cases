#!/usr/bin/env python3
"""Fluent Bit operational edge-case matrix.

Each case runs a naive configuration (expected to show the problem) and a mitigated
one, then reports loss / duplicates measured by the sink. Results go to
results/edge-cases.json (path given by --out).

  python3 harness/edge_cases.py --only C1,C3 --out results/edge-cases.json
"""
import argparse
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import (  # noqa: E402
    SINK_PORT, Sink, case_dirs, drain, fb_kill, fb_logs, fb_metrics, fb_rm, fb_start,
    fb_stop, prom_pick, start_writer, write_conf,
)

FB = "fb-edge"
LOG_DIR = None  # set by main(): full Fluent Bit logs per variant
KEYWORDS = ["paused", "overlimit", "retry", "retries", "dropped", "error", "stuck",
            "skip", "rotat", "re-read", "truncat", "parser", "multiline"]


# ------------------------------------------------------------ event helpers
def at_status(code):
    return lambda ctx: ctx["sink"].set_status(code)


def at_kill():
    return lambda ctx: fb_kill(FB)


def at_start():
    return lambda ctx: fb_start(FB, ctx["base"])


def at_snap(key):
    return lambda ctx: ctx["snaps"].__setitem__(key, prom_pick(fb_metrics()))


def count_hits(text):
    low = text.lower()
    return {k: low.count(k) for k in KEYWORDS if low.count(k)}


# ------------------------------------------------------------ generic runner
def run_variant(case_id, label, conf_kw, *, schedule=None, pad=150, rotate=None,
                rotate_every=0, long_at=None, long_size=0, events=(), pre=None,
                key="unique", drain_timeout=150, note=""):
    """Run one variant.

    schedule: writer schedule (used for seq-numbered lines), or None.
    pre(log_path) -> expected record count, for files written before Fluent Bit starts.
    key: which sink counter the drain waits for ("unique" or "received").
    """
    conf_kw = dict(conf_kw)
    path_glob = conf_kw.pop("path", "/logs/app.log")
    base = case_dirs(case_id, label)
    log = os.path.join(base, "logs", "app.log")
    sink = Sink(SINK_PORT)
    ctx = {"sink": sink, "base": base, "snaps": {}}
    t_start = time.time()
    result = {"case": case_id, "variant": label, "note": note}
    try:
        write_conf(base, path=path_glob, **conf_kw)
        expected = None
        if pre:
            expected = pre(log)
        if schedule:
            fb_start(FB, base)
            writer = start_writer(log, schedule, pad, rotate, rotate_every, long_at, long_size)
            pending = sorted(events, key=lambda e: e[0])
            t0 = time.time()
            while writer.poll() is None:
                if pending and time.time() - t0 >= pending[0][0]:
                    pending.pop(0)[1](ctx)
                else:
                    time.sleep(0.1)
            out = writer.stdout.read().strip()
            expected = int(out)
            result["written"] = expected
        else:
            fb_start(FB, base)
            for t, fn in sorted(events, key=lambda e: e[0]):
                time.sleep(max(0, t - (time.time() - t_start)))
                fn(ctx)
        result["drain_s"] = drain(sink, expected, timeout=drain_timeout, quiet=10, key=key)
        st = sink.stats()
        result.update(st)
        result["expected"] = expected
        result["loss"] = expected - st["unique"] if schedule else None
        logs = fb_logs(FB)
        result["fb_log_hits"] = count_hits(logs)
        if LOG_DIR:
            os.makedirs(LOG_DIR, exist_ok=True)
            name = f"{case_id}-{os.path.basename(base)}.log"
            with open(os.path.join(LOG_DIR, name), "w") as f:
                f.write(logs)
        result["snapshots"] = ctx["snaps"]
        result["final_metrics"] = prom_pick(fb_metrics())
    finally:
        fb_stop(FB)
        fb_rm(FB)
        sink.close()
    result["wall_s"] = round(time.time() - t_start, 1)
    result["conf_path"] = os.path.join(base, "conf", "fluent-bit.conf")
    print(f"  [{case_id}] {label}: written={result.get('expected')} unique={result['unique']} "
          f"loss={result.get('loss')} dups={result['dups']} received={result['received']}",
          flush=True)
    return result


# ------------------------------------------------------------ cases
def c1_outage_retry():
    base_kw = dict(rotate_wait=5)
    return [
        run_variant("C1", "A-memory-retry3", dict(base_kw, storage="memory", retry="3"),
                    schedule=[(1000, 60)],
                    events=[(5, at_status(503)), (30, at_snap("during_outage")),
                            (35, at_status(200))],
                    note="503 for 30 s; retry_limit 3 (memory)"),
        run_variant("C1", "B-filesystem-no_limits", dict(base_kw, storage="filesystem",
                                                         retry="no_limits"),
                    schedule=[(1000, 60)],
                    events=[(5, at_status(503)), (30, at_snap("during_outage")),
                            (35, at_status(200))],
                    note="503 for 30 s; no_limits + filesystem buffer"),
    ]


def c2_backpressure():
    return [
        run_variant("C2", "A-memory-mem_buf_limit-2M", dict(storage="memory", mem_buf="2M",
                                                            retry="no_limits"),
                    schedule=[(5000, 40)],
                    events=[(5, at_status(503)), (25, at_status(200))],
                    note="mem_buf_limit 2M, 20 s outage at 5k lines/s: expect pause, not loss"),
        run_variant("C2", "B-filesystem-total_limit-10M", dict(storage="filesystem",
                                                               total_limit="10M",
                                                               retry="no_limits"),
                    schedule=[(5000, 60)],
                    events=[(5, at_status(503)), (62, at_status(200))],
                    note="storage.total_limit_size 10M, 60 s outage at 5k lines/s: "
                         "expect oldest chunks dropped"),
    ]


def c3_restart():
    sched = [(1000, 30)]
    ev = [(10, at_kill()), (20, at_start())]
    return [
        run_variant("C3", "A-memory+db-kill9", dict(storage="memory", db=True),
                    schedule=sched, events=ev,
                    note="SIGKILL at 10 s, restart at 20 s; in-memory chunks are lost"),
        run_variant("C3", "B-filesystem+db-kill9", dict(storage="filesystem", db=True),
                    schedule=sched, events=ev,
                    note="same, filesystem buffer + DB offsets (recommended)"),
        run_variant("C3", "C-filesystem-no-db-read_from_head-off",
                    dict(storage="filesystem", db=False, read_from_head=False),
                    schedule=sched, events=ev,
                    note="no DB: restart resumes at file END, lines written while down are lost"),
        run_variant("C3", "D-filesystem-no-db-read_from_head-on",
                    dict(storage="filesystem", db=False, read_from_head=True),
                    schedule=sched, events=ev,
                    note="no DB + read_from_head on: whole file re-read, duplicates"),
    ]


def c4_rotation():
    sched = [(1000, 40)]
    rot = dict(rotate="rename", rotate_every=10)
    return [
        run_variant("C4", "A-rename-exact-path", dict(storage="filesystem", db=True),
                    schedule=sched, **rot,
                    note="rename-and-create every 10 s, exact path"),
        run_variant("C4", "B-rename-glob-path", dict(storage="filesystem", db=True,
                                                     path="/logs/app*"),
                    schedule=sched, **rot,
                    note="same, but glob 'app*' also matches app.log.1 -> duplicates"),
        run_variant("C4", "C-copytruncate-exact-path", dict(storage="filesystem", db=True),
                    schedule=sched, rotate="copytruncate", rotate_every=10,
                    note="copytruncate every 10 s"),
    ]


def _pre_multiline(log):
    with open(log, "w") as f:
        for i in range(200):
            f.write(f"2026-12-13 10:00:{i % 60:02d}.000 ERROR order failed id={i}\n")
            f.write(f"java.lang.IllegalStateException: boom id={i}\n")
            for j in range(3):
                f.write(f"\tat app.Service.step{j}(Service.java:{j + 10})\n")
    return 200 * 5  # physical lines


def c5_multiline():
    return [
        run_variant("C5", "A-no-multiline", dict(read_from_head=True, multiline=False),
                    pre=_pre_multiline, key="received",
                    note="200 stack traces x 5 lines; expect 1000 records (fragmented)"),
        run_variant("C5", "B-multiline-parser", dict(read_from_head=True, multiline=True),
                    pre=_pre_multiline, key="received",
                    note="multiline.parser app_java; expect 200 records"),
    ]


def _pre_malformed(log):
    with open(log, "w") as f:
        for i in range(1000):
            if i % 10 == 0:
                f.write(f"BROKEN not json {{{{ n={i}\n")
            else:
                f.write(f'{{"seq":{i},"ts":{time.time():.3f},"msg":"ok"}}\n')
    return 1000


def c6_malformed():
    return [
        run_variant("C6", "A-no-parser", dict(read_from_head=True), pre=_pre_malformed,
                    key="received", note="10% non-JSON lines, no parser filter"),
        run_variant("C6", "B-parser-json-reserve_data", dict(read_from_head=True,
                                                             parser_filter=True),
                    pre=_pre_malformed, key="received",
                    note="parser filter json + reserve_data: failed parses must survive"),
    ]


def c7_long_line():
    sched = [(500, 20)]
    kw = dict(storage="filesystem", db=True, buffer_max="16k")
    return [
        run_variant("C7", "A-skip_long_lines-off", dict(kw, skip_long=False), schedule=sched,
                    long_at=2500, long_size=200_000,
                    note="one 200 KB line vs buffer_max 16k: tail stops reading the file"),
        run_variant("C7", "B-skip_long_lines-on", dict(kw, skip_long=True), schedule=sched,
                    long_at=2500, long_size=200_000,
                    note="skip_long_lines on: only the oversized line should be lost"),
    ]


CASES = {"C1": c1_outage_retry, "C2": c2_backpressure, "C3": c3_restart,
         "C4": c4_rotation, "C5": c5_multiline, "C6": c6_malformed, "C7": c7_long_line}


def main():
    global LOG_DIR
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", default="")
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    LOG_DIR = os.path.join(os.path.dirname(os.path.abspath(a.out)), "fb-logs")
    wanted = [c for c in a.only.split(",") if c] or list(CASES)
    # Keep results of cases not re-run this time, replace the ones that are.
    existing = []
    if os.path.exists(a.out):
        with open(a.out) as f:
            existing = [r for r in json.load(f) if r["case"] not in wanted]
    results = []
    for cid in wanted:
        print(f"== {cid}", flush=True)
        results += CASES[cid]()
        with open(a.out, "w") as f:
            json.dump(sorted(existing + results, key=lambda r: r["case"]), f, indent=2,
                      default=str)
    print("done ->", a.out)


if __name__ == "__main__":
    main()
