#!/usr/bin/env python3
"""Live HTTP stress: queries and uploads concurrently against a running stack.

Usage: python3 -I scripts/stress_http.py http://127.0.0.1:8011
Every query response is validated for shape/self-consistency; every response
must be one of the known good states. Uploads alternate between header-only
gap patches (stable event fingerprint) and event-bearing replacements.
"""

from __future__ import annotations

import json
import sys
import threading
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SAMPLES = ROOT / "samples"
HEADER = "cpu,ts,task,pid,event,prev_state,next_task,next_pid"
CAP = "stress"


def post(base, core, start, end, data, gaps=""):
    boundary = "----stress"
    body = bytearray()
    for name, value in {
        "core": str(core), "covered_start": str(start),
        "covered_end": str(end), "gaps": gaps,
    }.items():
        body.extend(f"--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n".encode())
    body.extend(
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"f.csv\"\r\n"
        "Content-Type: text/csv\r\n\r\n".encode()
    )
    body.extend(data + b"\r\n" + f"--{boundary}--\r\n".encode())
    req = urllib.request.Request(
        f"{base}/api/captures/{CAP}/segments", data=bytes(body),
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"}, method="POST",
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        return resp.status, json.loads(resp.read())


def query(base):
    with urllib.request.urlopen(
        f"{base}/api/captures/{CAP}/waits?thread=worker&pid=4242&ts=5.3", timeout=15
    ) as resp:
        return json.loads(resp.read())


def main(base: str) -> int:
    core0 = (SAMPLES / "core0_full.csv").read_bytes()
    core1 = (SAMPLES / "core1_full.csv").read_bytes()
    assert post(base, 0, 0, 8, core0)[0] == 200
    assert post(base, 1, 0, 8, core1, gaps="2.1-3.2")[0] == 200

    errors: list[str] = []
    counts = {"queries": 0, "timed": 0, "review": 0, "uploads": 0, "rejected": 0}
    lock = threading.Lock()
    stop = threading.Event()

    def reader():
        while not stop.is_set():
            try:
                w = query(base)
                assert set(w) == {
                    "thread", "pid", "start_ts", "end_ts", "duration_ms", "start_reason",
                    "wake_core", "target_core", "status", "review_reason", "evidence",
                }
                assert w["thread"] == "worker" and w["target_core"] in ("0", "1")
                if w["status"] == "timed":
                    assert w["duration_ms"] is not None and w["start_ts"] is not None
                    tag = "timed"
                else:
                    assert w["status"] == "needs_review" and w["duration_ms"] is None
                    tag = "review"
                with lock:
                    counts["queries"] += 1
                    counts[tag] += 1
            except Exception as exc:  # pragma: no cover
                errors.append(f"query: {exc!r}")
                stop.set()

    def writer():
        i = 0
        while not stop.is_set():
            try:
                if i % 2:
                    status, _ = post(base, 1, 2.1, 3.2, (HEADER + "\n").encode())
                else:
                    status, _ = post(base, 1, 0, 8, core1, gaps="2.1-3.2")
                assert status == 200
                with lock:
                    counts["uploads"] += 1
                i += 1
            except Exception as exc:  # pragma: no cover
                errors.append(f"upload: {exc!r}")
                stop.set()

    threads = [threading.Thread(target=reader) for _ in range(6)]
    threads.append(threading.Thread(target=writer))
    for t in threads:
        t.start()
    threading.Event().wait(8.0)
    stop.set()
    for t in threads:
        t.join()

    # one deliberately bad upload must be rejected and leave data queryable
    try:
        post(base, 1, 0, 8, b"cpu,ts,task,pid,event\n1,oops,x,1,sched_wakeup")
    except urllib.error.HTTPError as exc:
        assert exc.code == 422
        with lock:
            counts["rejected"] += 1
    final = query(base)
    print(json.dumps(counts, indent=2))
    print("final:", final["status"], final.get("review_reason"), final.get("duration_ms"))
    if errors:
        print("ERRORS:", errors)
        return 1
    assert counts["queries"] > 100 and counts["uploads"] >= 5 and counts["rejected"] == 1
    print("STRESS OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1].rstrip("/")))
