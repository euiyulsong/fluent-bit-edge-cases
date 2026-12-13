"""Shared helpers for the Fluent Bit edge-case harness.

- Sink: loopback HTTP receiver (Fluent Bit `http` output target). It counts every
  sequence number it receives, so loss (never arrived) and duplicates (arrived more
  than once) are measured exactly. It can be told to answer 503 to simulate an
  output outage.
- Writer: appends numbered JSON lines to a log file at a scheduled rate, with
  optional rotation (rename-and-create or copytruncate) and one oversized line.
- Fluent Bit control: runs the official container with --network host.
"""
import json
import os
import re
import shutil
import subprocess
import tempfile
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

FB_IMAGE = os.environ.get("FB_IMAGE", "fluent/fluent-bit:4.2")
SINK_PORT = 18080
FB_HTTP_PORT = 2020
RUNS = os.environ.get("FB_RUNS_DIR", os.path.join(tempfile.gettempdir(), "fb-edge-runs"))
MAXSEQ = 40_000_000
LAG_BUCKETS = 6000  # 0.1 s buckets, up to 600 s
SEQ_RE = re.compile(r'"seq":\s*(\d+)')
TS_RE = re.compile(r'"ts":\s*([0-9.]+)')
WRITER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "writer.py")


# ---------------------------------------------------------------- sink
def _parse_body(body: bytes):
    try:
        obj = json.loads(body)
        return obj if isinstance(obj, list) else [obj]
    except ValueError:
        out = []
        for line in body.split(b"\n"):
            if not line.strip():
                continue
            try:
                out.append(json.loads(line))
            except ValueError:
                out.append({"log": line.decode(errors="replace")})
        return out


def _extract(rec):
    """Return (seq, ts) for a record, whether or not the parser split the fields."""
    if isinstance(rec, dict):
        if "seq" in rec:
            try:
                return int(rec["seq"]), float(rec.get("ts") or 0) or None
            except (TypeError, ValueError):
                return None, None
        s = rec.get("log")
        if isinstance(s, str):
            m = SEQ_RE.search(s)
            if m:
                t = TS_RE.search(s)
                return int(m.group(1)), (float(t.group(1)) if t else None)
    return None, None


def _read_chunked(rfile):
    data = b""
    while True:
        size = int(rfile.readline().strip(), 16)
        if size == 0:
            rfile.readline()
            break
        data += rfile.read(size)
        rfile.readline()
    return data


class Sink:
    def __init__(self, port=SINK_PORT):
        self.lock = threading.Lock()
        self.status = 200
        self.seen = bytearray(MAXSEQ)
        self.received = self.unique = self.dups = self.noseq = self.overflow = 0
        self.requests = self.rejected = 0
        self.max_seq = -1
        self.lag = [0] * LAG_BUCKETS
        self.lag_max = 0.0
        sink = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def do_POST(self):
                if "chunked" in self.headers.get("Transfer-Encoding", "").lower():
                    body = _read_chunked(self.rfile)
                else:
                    length = int(self.headers.get("Content-Length") or 0)
                    body = self.rfile.read(length) if length else b""
                if sink.status != 200:
                    with sink.lock:
                        sink.rejected += 1
                    self.send_response(sink.status)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                sink.ingest(body)
                self.send_response(200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"ok")

        self.server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
        self.server.daemon_threads = True
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def ingest(self, body: bytes):
        now = time.time()
        recs = _parse_body(body)
        with self.lock:
            self.requests += 1
            for rec in recs:
                self.received += 1
                seq, ts = _extract(rec)
                if seq is None:
                    self.noseq += 1
                    continue
                if seq >= MAXSEQ:
                    self.overflow += 1
                    continue
                if seq > self.max_seq:
                    self.max_seq = seq
                v = self.seen[seq]
                if v:
                    self.dups += 1
                else:
                    self.unique += 1
                if v < 255:
                    self.seen[seq] = v + 1
                if ts:
                    lag = now - ts
                    self.lag[min(LAG_BUCKETS - 1, max(0, int(lag * 10)))] += 1
                    if lag > self.lag_max:
                        self.lag_max = lag

    def set_status(self, code: int):
        self.status = code

    def _pct(self, total, p):
        if total == 0:
            return None
        target = total * p
        acc = 0
        for i, c in enumerate(self.lag):
            acc += c
            if acc >= target:
                return round(i / 10, 1)
        return None

    def stats(self):
        with self.lock:
            lagged = sum(self.lag)
            return {
                "received": self.received, "unique": self.unique, "dups": self.dups,
                "noseq": self.noseq, "overflow": self.overflow, "requests": self.requests,
                "rejected_503": self.rejected, "max_seq": self.max_seq,
                "lag_p50_s": self._pct(lagged, 0.50), "lag_p99_s": self._pct(lagged, 0.99),
                "lag_max_s": round(self.lag_max, 1),
            }

    def close(self):
        self.server.shutdown()
        self.server.server_close()


def drain(sink, expected, timeout=180, quiet=10, key="unique"):
    """Wait until `expected` has been reached on `key`, or the count stops moving."""
    t0 = time.time()
    last, last_change = -1, time.time()
    while time.time() - t0 < timeout:
        u = sink.stats()[key]
        if u != last:
            last, last_change = u, time.time()
        if u >= expected:
            break
        if time.time() - last_change > quiet:
            break
        time.sleep(0.5)
    return round(time.time() - t0, 1)


# ---------------------------------------------------------------- writer
def make_lines(start, n, pad):
    if n <= 0:
        return b""
    filler = "x" * pad
    now = time.time()
    return "".join(
        f'{{"seq":{s},"ts":{now:.3f},"level":"INFO","msg":"{filler}"}}\n'
        for s in range(start, start + n)
    ).encode()


def write_fd(fd, data: bytes):
    view = memoryview(data)
    while view:
        view = view[os.write(fd, view):]


def write_batch(fd, start, n, pad, long_at=None, long_size=0):
    parts, cur, end = [], start, start + n
    if long_at is not None and cur <= long_at < end:
        parts.append(make_lines(cur, long_at - cur, pad))
        parts.append(make_lines(long_at, 1, long_size))
        cur = long_at + 1
    parts.append(make_lines(cur, end - cur, pad))
    write_fd(fd, b"".join(parts))


def run_schedule(path, schedule, pad=150, start_seq=0, rotate=None, rotate_every=0,
                 long_at=None, long_size=0):
    """schedule: [(lines_per_sec, seconds), ...]. Returns next seq (= lines written)."""
    seq = start_seq
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    last_rot = time.monotonic()
    for rate, secs in schedule:
        t0, done = time.monotonic(), 0
        while True:
            el = time.monotonic() - t0
            if el >= secs:
                break
            target = int(rate * el) - done
            if target > 0:
                n = min(target, 5000)
                write_batch(fd, seq, n, pad, long_at, long_size)
                seq += n
                done += n
            else:
                time.sleep(0.002)
            if rotate and time.monotonic() - last_rot >= rotate_every:
                if rotate == "rename":
                    os.close(fd)
                    os.replace(path, path + ".1")
                    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
                elif rotate == "copytruncate":
                    shutil.copyfile(path, path + ".1")
                    os.ftruncate(fd, 0)
                last_rot = time.monotonic()
    os.close(fd)
    return seq


def start_writer(path, schedule, pad=150, rotate=None, rotate_every=0, long_at=None, long_size=0):
    sched = ",".join(f"{r}:{s}" for r, s in schedule)
    cmd = ["python3", "-I", WRITER, "--path", path, "--schedule", sched, "--pad", str(pad)]
    if rotate:
        cmd += ["--rotate", rotate, "--rotate-every", str(rotate_every)]
    if long_at is not None:
        cmd += ["--long-at", str(long_at), "--long-size", str(long_size)]
    return subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True)


# ---------------------------------------------------------------- Fluent Bit control
def fb_start(name, case_dir):
    subprocess.run(["docker", "rm", "-f", name], capture_output=True)
    cmd = ["docker", "run", "-d", "--name", name, "--network", "host",
           "--user", f"{os.getuid()}:{os.getgid()}",
           "-v", f"{case_dir}/conf:/conf:ro",
           "-v", f"{case_dir}/logs:/logs",
           "-v", f"{case_dir}/data:/data",
           FB_IMAGE, "-c", "/conf/fluent-bit.conf"]
    r = subprocess.run(cmd, capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(r.stderr)
    for _ in range(60):
        try:
            fb_metrics()
            return
        except OSError:
            time.sleep(0.5)
    raise RuntimeError("fluent-bit did not become ready")


def fb_stop(name):
    subprocess.run(["docker", "stop", "-t", "20", name], capture_output=True)


def fb_kill(name):
    subprocess.run(["docker", "kill", "-s", "KILL", name], capture_output=True)


def fb_rm(name):
    subprocess.run(["docker", "rm", "-f", name], capture_output=True)


def fb_logs(name):
    r = subprocess.run(["docker", "logs", name], capture_output=True, text=True)
    return r.stdout + r.stderr


def fb_metrics():
    return urllib.request.urlopen(
        f"http://127.0.0.1:{FB_HTTP_PORT}/api/v2/metrics/prometheus", timeout=3
    ).read().decode()


def prom_pick(text, keywords=("retries", "dropped", "errors", "storage_", "input_records",
                              "output_proc_records")):
    out = {}
    for line in text.splitlines():
        if not line or line.startswith("#") or not any(k in line for k in keywords):
            continue
        key, _, val = line.rpartition(" ")
        try:
            out[key] = float(val)
        except ValueError:
            pass
    return out


# ---------------------------------------------------------------- config
def make_conf(*, storage="memory", mem_buf=None, retry="no_limits", total_limit=None,
              db=False, read_from_head=False, path="/logs/app.log", rotate_wait=5,
              skip_long=True, buffer_max="16k", multiline=False, parser_filter=False,
              flush=1, workers=None, scheduler_cap=10, sink_port=SINK_PORT):
    lines = [
        "[SERVICE]",
        f"    flush                     {flush}",
        "    log_level                 info",
        "    parsers_file              /conf/parsers.conf",
        "    http_server               on",
        "    http_listen               0.0.0.0",
        f"    http_port                 {FB_HTTP_PORT}",
        "    storage.path              /data/storage",
        "    storage.sync              normal",
        "    storage.backlog.mem_limit 5M",
        f"    scheduler.cap             {scheduler_cap}",
        "",
        "[INPUT]",
        "    name             tail",
        "    tag              app",
        f"    path             {path}",
        f"    read_from_head   {'on' if read_from_head else 'off'}",
        "    refresh_interval 1",
        f"    rotate_wait      {rotate_wait}",
        f"    storage.type     {storage}",
        f"    skip_long_lines  {'on' if skip_long else 'off'}",
        f"    buffer_max_size  {buffer_max}",
        f"    buffer_chunk_size {buffer_max}",
    ]
    if mem_buf:
        lines.append(f"    mem_buf_limit    {mem_buf}")
    if db:
        lines += ["    db               /data/tail.db", "    db.sync          normal"]
    if multiline:
        lines.append("    multiline.parser app_java")
    lines.append("")
    if parser_filter:
        lines += ["[FILTER]", "    name       parser", "    match      app", "    key_name   log",
                  "    parser     json", "    reserve_data on", ""]
    lines += [
        "[OUTPUT]",
        "    name             http",
        "    match            app",
        "    host             127.0.0.1",
        f"    port             {sink_port}",
        "    uri              /ingest",
        "    format           json",
        f"    retry_limit      {retry}",
    ]
    if total_limit:
        lines.append(f"    storage.total_limit_size {total_limit}")
    if workers:
        lines.append(f"    workers          {workers}")
    return "\n".join(lines) + "\n"


PARSERS = """[PARSER]
    name   json
    format json

[MULTILINE_PARSER]
    name          app_java
    type          regex
    flush_timeout 1000
    rule          "start_state"  "/^\\d{4}-\\d{2}-\\d{2} /"  "cont"
    rule          "cont"         "/^(?!\\d{4}-\\d{2}-\\d{2} ).*/"  "cont"
"""


def case_dirs(case_id, label):
    base = os.path.join(RUNS, case_id, re.sub(r"[^a-zA-Z0-9]+", "-", label).strip("-"))
    shutil.rmtree(base, ignore_errors=True)
    for sub in ("conf", "logs", "data"):
        os.makedirs(os.path.join(base, sub), exist_ok=True)
    with open(os.path.join(base, "conf", "parsers.conf"), "w") as f:
        f.write(PARSERS)
    return base


def write_conf(base, **kw):
    text = make_conf(**kw)
    with open(os.path.join(base, "conf", "fluent-bit.conf"), "w") as f:
        f.write(text)
    return text
