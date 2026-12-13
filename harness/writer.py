#!/usr/bin/env python3
"""Append numbered JSON log lines to a file on a schedule.

Example:
  writer.py --path /logs/app.log --schedule 5000:240,40000:300 --pad 150 \
            --rotate rename --rotate-every 60
Prints the total number of lines written (= next seq) on stdout.
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import run_schedule  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--path", required=True)
    ap.add_argument("--schedule", required=True, help="rate:seconds,rate:seconds,...")
    ap.add_argument("--pad", type=int, default=150)
    ap.add_argument("--start-seq", type=int, default=0)
    ap.add_argument("--rotate", choices=["rename", "copytruncate"])
    ap.add_argument("--rotate-every", type=float, default=0)
    ap.add_argument("--long-at", type=int)
    ap.add_argument("--long-size", type=int, default=0)
    a = ap.parse_args()
    sched = [(float(r), float(s)) for r, s in (p.split(":") for p in a.schedule.split(","))]
    total = run_schedule(a.path, sched, a.pad, a.start_seq, a.rotate, a.rotate_every,
                         a.long_at, a.long_size)
    print(total, flush=True)


if __name__ == "__main__":
    main()
