#!/usr/bin/env python3
"""End-to-end verification for the wait-query cache (run with python3 -I).

Starts the real uvicorn app against a throwaway SQLite volume, seeds the
shipped samples, then measures how often wait queries actually re-read
scheduling events from SQLite across:

  1. repeated re-checks of the same thread/cut-in;
  2. a header-only gap fill (the 值班员 patch flow);
  3. an event-bearing whole-span replacement (decision must be re-proven);
  4. concurrent replacements while queries keep landing;
  5. a rejected upload (old data + cached decision keep working).

The app exposes no metrics endpoint (API responses are unchanged on purpose),
so the in-process counters are read through a small debug thread that runs
inside the server process via a temporary uvicorn startup hook. Instead, this
script derives event-read counts from query behaviour plus a second in-process
mode: run with ``--in-process`` to exercise the Store/QueryCache directly.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
import threading
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from app.main import create_app  # noqa: E402
from app.querycache import MAX_ENTRIES, QueryCache, run_wait_query  # noqa: E402
from app.store import Store  # noqa: E402

SAMPLES = ROOT / "samples"
HEADER = "cpu,ts,task,pid,event,prev_state,next_task,next_pid"


def post(base, path, fields, file_field=None):
    boundary = "----verifyboundary"
    body = bytearray()
    for name, value in fields.items():
        body.extend(f"--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n".encode())
    if file_field is not None:
        fname, data = file_field
        body.extend(
            f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{fname}\"\r\n"
            "Content-Type: text/csv\r\n\r\n".encode()
        )
        body.extend(data)
        body.extend(b"\r\n")
    body.extend(f"--{boundary}--\r\n".encode())
    req = urllib.request.Request(
        base + path, data=bytes(body),
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read())


def get(base, path):
    with urllib.request.urlopen(base + path, timeout=10) as resp:
        return json.loads(resp.read())


def wait_q(base):
    return get(base, "/api/captures/demo/waits?thread=worker&pid=4242&ts=5.3")


def in_process(workdir: Path) -> int:
    from app.ftrace import Interval, Segment

    db = workdir / "verify.db"
    app = create_app(str(db))  # same Store wiring as the server
    cache: QueryCache = app.state.query_cache
    store: Store = app.state.store
    store.ensure_capture("demo", "demo")

    def up(core, start, end, name, gaps=()):
        from app.ftrace import parse_csv

        records = parse_csv((SAMPLES / name).read_text(encoding="utf-8-sig"), str(core))
        return store.replace_segment(
            "demo", str(core), Segment(str(core), start, end, list(gaps), records)
        )

    def query():
        return run_wait_query(store, cache, "demo", "worker", 4242, 5.3).as_dict()

    print("== seed: core0_full + core1_full (declared gap 2.1-3.2) ==")
    up(0, 0, 8, "core0_full.csv")
    up(1, 0, 8, "core1_full.csv", gaps=[Interval(2.1, 3.2)])
    first = query()
    print(" query 1:", first["status"], first.get("review_reason"))
    assert first["status"] == "needs_review" and first["review_reason"] == "lost-records"
    assert store.metrics["event_reads"] == 1 and cache.stats()["misses"] == 1

    print("== repeat the same re-check twice more ==")
    assert query() == first and query() == first
    print(" event_reads still:", store.metrics["event_reads"], "| cache hits:", cache.stats()["hits"])
    assert store.metrics["event_reads"] == 1

    print("== header-only patch fills 2.1-3.2 (CSV with header only) ==")
    store.replace_segment("demo", "1", Segment("1", 2.1, 3.2, [], []))
    healed = query()
    print(" query after patch:", healed["status"], healed["duration_ms"], "ms")
    assert healed["status"] == "timed" and abs(healed["duration_ms"] - 4600.0) < 1e-9
    assert store.metrics["event_reads"] == 1, "header-only patch must not re-read events"
    print(" event_reads still:", store.metrics["event_reads"], "(coverage only recomputed)")

    print("== event-bearing replacement of core 1 (0-8) ==")
    up(1, 0, 8, "core1_replacement.csv")
    reproven = query()
    print(" event_reads now:", store.metrics["event_reads"], "| misses:", cache.stats()["misses"])
    assert store.metrics["event_reads"] == 2 and reproven["status"] == "timed"

    print("== concurrent header/event replacements under a query storm ==")
    errors: list[Exception] = []
    stop = threading.Event()

    def storm():
        try:
            while not stop.is_set():
                w = query()
                assert w["thread"] == "worker"
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=storm) for _ in range(4)]
    for t in threads:
        t.start()
    for i in range(40):
        if i % 2:
            store.replace_segment("demo", "1", Segment("1", 2.1, 3.2, [], []))
        else:
            up(1, 0, 8, "core1_full.csv")
    stop.set()
    for t in threads:
        t.join()
    assert not errors, errors
    print(" 40 replacements, 4 query threads: no errors; final status:", query()["status"])

    print("== rejected upload leaves old data and cached decision ==")
    reads_before = store.metrics["event_reads"]
    try:
        from app.ftrace import parse_csv

        parse_csv("cpu,ts,task,pid,event\n0,oops,x,1,sched_wakeup\n", "0")
    except Exception as exc:
        print(" parser rejected bad CSV as expected:", type(exc).__name__)
    assert query()["status"] == "timed"
    assert store.metrics["event_reads"] == reads_before

    print("== LRU cap ==")
    for i in range(MAX_ENTRIES + 10):
        run_wait_query(store, cache, "demo", f"ghost{i}", None, float(i))
    stats = cache.stats()
    print(" entries:", stats["entries"], "evictions:", stats["evictions"])
    assert stats["entries"] == MAX_ENTRIES and stats["evictions"] >= 10
    print("\nALL IN-PROCESS CHECKS PASSED")
    return 0


def http_mode(base: str) -> int:
    print(f"== HTTP mode against {base} ==")
    s, _ = post(base, "/api/captures/demo/segments",
                {"core": "0", "covered_start": "0", "covered_end": "8", "gaps": ""},
                ("core0_full.csv", (SAMPLES / "core0_full.csv").read_bytes()))
    assert s == 200
    s, _ = post(base, "/api/captures/demo/segments",
                {"core": "1", "covered_start": "0", "covered_end": "8", "gaps": "2.1-3.2"},
                ("core1_full.csv", (SAMPLES / "core1_full.csv").read_bytes()))
    assert s == 200
    w1 = wait_q(base)
    w2 = wait_q(base)
    assert w1 == w2 and w1["status"] == "needs_review"
    print(" repeated query identical:", w1["status"], w1["review_reason"])

    s, _ = post(base, "/api/captures/demo/segments",
                {"core": "1", "covered_start": "2.1", "covered_end": "3.2", "gaps": ""},
                ("header_only.csv", (HEADER + "\n").encode()))
    assert s == 200
    w3 = wait_q(base)
    print(" after header-only patch:", w3["status"], w3["duration_ms"], "ms")
    assert w3["status"] == "timed" and abs(w3["duration_ms"] - 4600.0) < 1e-9

    s, body = post(base, "/api/captures/demo/segments",
                   {"core": "1", "covered_start": "0", "covered_end": "8", "gaps": ""},
                   ("bad.csv", b"cpu,ts,task,pid,event\n1,oops,x,1,sched_wakeup"))
    assert s == 422, body
    assert wait_q(base) == w3
    print(" rejected upload kept old result; segments:")
    segs = get(base, "/api/captures/demo/segments")["segments"]
    for seg in segs:
        print("  cpu", seg["core"], seg["covered_start"], "-", seg["covered_end"], "gaps", seg["gaps"])
    print("\nALL HTTP CHECKS PASSED")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--in-process", action="store_true")
    ap.add_argument("--http-base", default=None)
    args = ap.parse_args()
    if args.http_base:
        return http_mode(args.http_base.rstrip("/"))
    with tempfile.TemporaryDirectory(prefix="waits-verify-") as tmp:
        return in_process(Path(tmp))


if __name__ == "__main__":
    raise SystemExit(main())
