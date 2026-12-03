"""Tests for the wait-query event-decision cache.

Covers:
* repeated re-checks after header-only gap fills reuse the cached cut-in/start
  decision (no re-read of scheduling events from SQLite);
* replacing an excerpt that carries events forces the decision to be re-proven;
* an event surviving in another valid excerpt is still treated as one event;
* one query always reads a single committed snapshot while uploads commit;
* a failed upload keeps the old data and the reusable decision;
* the process-local cache holds at most 128 query decisions (LRU).
"""

from __future__ import annotations

import threading

import pytest
from fastapi.testclient import TestClient

from app.main import create_app
from app.querycache import MAX_ENTRIES, QueryCache, run_wait_query
from app.store import Store

HEADER = "cpu,ts,task,pid,event,prev_state,next_task,next_pid"


def csv(*lines):
    return (HEADER + "\n" + "\n".join(lines)).encode()


CORE0 = csv(
    "0,1.0,app,7,sched_switch,S,idle,0",
    "0,6.0,idle,0,sched_switch,R,app,7",
)
CORE1 = csv("1,2.0,app,7,sched_wakeup")


@pytest.fixture()
def client(tmp_path):
    app = create_app(str(tmp_path / "t.db"))
    with TestClient(app) as c:
        yield c


@pytest.fixture()
def ctx(client):
    app = client.app
    return client, app.state.store, app.state.query_cache


def upload(c, core, start, end, body, gaps=""):
    return c.post(
        "/api/captures/demo/segments",
        data={"core": str(core), "covered_start": str(start), "covered_end": str(end), "gaps": gaps},
        files={"file": ("e.csv", body, "text/csv")},
    )


def waits(client, ts="6.0", thread="app", pid=7):
    return client.get(
        "/api/captures/demo/waits",
        params={"thread": thread, "ts": ts, "pid": pid},
    ).json()


def seed_full(client):
    assert upload(client, "0", 0, 10, CORE0).status_code == 200
    # core 1 declares a dropped-record hole over the sleeping window
    assert upload(client, "1", 0, 10, CORE1, gaps="3.0-5.0").status_code == 200


def test_header_only_patch_reuses_cached_decision(ctx):
    client, store, cache = ctx
    seed_full(client)
    before = waits(client)
    assert before["status"] == "needs_review"
    assert before["review_reason"] == "lost-records"
    assert cache.stats()["misses"] == 1
    assert store.metrics["event_reads"] == 1
    rows_after_first = store.metrics["event_rows_read"]

    # Re-checking the exact same thread/cut-in: still one event read (the
    # decision is cached), coverage is recomputed each time.
    assert waits(client) == before
    assert store.metrics["event_reads"] == 1
    assert cache.stats()["hits"] == 1

    # Fill the hole with a header-only CSV: no events, so the event
    # fingerprint is unchanged and the decision must stay cached.
    assert upload(client, "1", 3, 5, csv()).status_code == 200
    after = waits(client)
    assert after["status"] == "timed"
    assert after["start_ts"] == 2.0
    assert after["start_reason"] == "first-wakeup"
    assert store.metrics["event_reads"] == 1  # no SQLite event re-read
    assert store.metrics["event_rows_read"] == rows_after_first
    assert cache.stats()["hits"] == 2


def test_header_only_replacing_header_only_keeps_decision(ctx):
    client, store, cache = ctx
    seed_full(client)
    assert waits(client)["status"] == "needs_review"
    # first patch covers 3..4 (header-only), still a hole at 4..5
    assert upload(client, "1", 3, 4, csv()).status_code == 200
    mid = waits(client)
    assert mid["review_reason"] == "lost-records"
    assert store.metrics["event_reads"] == 1
    # replace that header-only excerpt with another header-only excerpt
    assert upload(client, "1", 3, 4, csv()).status_code == 200
    assert waits(client) == mid
    assert store.metrics["event_reads"] == 1  # decision still reusable


def test_event_bearing_upload_reproves_decision(ctx):
    client, store, cache = ctx
    seed_full(client)
    assert waits(client)["status"] == "needs_review"
    assert store.metrics["event_reads"] == 1

    # Replace core-1's whole range with an excerpt carrying events: the cut-in
    # / start decision must be re-proven from the new committed event set.
    replacement = csv(
        "1,2.5,app,7,sched_wakeup",
        "1,6.0,idle,1,sched_switch,R,app,7",
    )
    assert upload(client, "1", 0, 10, replacement).status_code == 200
    after = waits(client)
    assert store.metrics["event_reads"] == 2  # forced re-read
    assert cache.stats()["misses"] == 2
    # new first wakeup at 2.5, cut-in at 6.0 on core 1
    assert after["start_ts"] == 2.5
    assert after["target_core"] == "1"


def test_event_still_in_other_excerpt_stays_one_event(ctx):
    client, store, cache = ctx
    seed_full(client)
    # Add a second core-1 excerpt that repeats the same wakeup line
    # (identical event seen from two valid excerpts must count once).
    assert upload(client, "1", 1.5, 2.5, CORE1).status_code == 200
    w = waits(client)
    cut_ins = client.get(
        "/api/captures/demo/cut-ins", params={"thread": "app", "pid": 7}
    ).json()["cut_ins"]
    # cut-in at 6.0 still appears exactly once
    assert [c["ts"] for c in cut_ins].count(6.0) == 1
    assert w["start_reason"] == "first-wakeup"


def test_failed_upload_keeps_old_data_and_cached_decision(ctx):
    client, store, cache = ctx
    seed_full(client)
    before = waits(client)
    reads = store.metrics["event_reads"]
    bad = upload(client, "1", 0, 10, csv("1,oops,app,7,sched_wakeup"))
    assert bad.status_code == 422
    # old excerpt still active, old decision still reusable
    assert waits(client) == before
    assert store.metrics["event_reads"] == reads
    assert cache.stats()["hits"] >= 1


def test_concurrent_replacements_during_queries(ctx):
    client, store, cache = ctx
    seed_full(client)
    errors: list[Exception] = []
    stop = threading.Event()

    def query_loop():
        try:
            while not stop.is_set():
                w = waits(client)
                assert w["thread"] == "app"
                assert w["status"] in ("timed", "needs_review")
                # every answer must be internally consistent: timed answers
                # always carry a duration and a start
                if w["status"] == "timed":
                    assert w["duration_ms"] is not None and w["start_ts"] is not None
        except Exception as exc:  # pragma: no cover - surfaced below
            errors.append(exc)

    workers = [threading.Thread(target=query_loop) for _ in range(4)]
    for t in workers:
        t.start()
    for i in range(30):
        if i % 2:
            # header-only patch: fingerprint stable
            upload(client, "1", 3, 5, csv())
        else:
            # event-bearing replacement: fingerprint changes
            upload(client, "1", 0, 10, CORE1, gaps="3.0-5.0")
    stop.set()
    for t in workers:
        t.join()
    assert not errors


def test_lru_cap_is_128(tmp_path):
    store = Store(str(tmp_path / "c.db"))
    store.ensure_capture("demo", "demo")
    cache = QueryCache()
    for i in range(MAX_ENTRIES + 25):
        run_wait_query(store, cache, "demo", f"t{i}", None, float(i))
    assert len(cache) == MAX_ENTRIES
    assert cache.stats()["evictions"] == 25
    # The oldest entries are gone; querying one again is a miss and evicts the
    # current LRU tail.
    before = cache.stats()["misses"]
    run_wait_query(store, cache, "demo", "t0", None, 0.0)
    assert cache.stats()["misses"] == before + 1
    assert len(cache) == MAX_ENTRIES


def test_snapshot_pins_one_committed_set(tmp_path):
    """Events and coverage inside one query come from the same snapshot, even
    if an upload commits between the two reads."""
    store = Store(str(tmp_path / "s.db"))
    store.ensure_capture("demo", "demo")
    cache = QueryCache()
    from app.ftrace import Segment, parse_csv

    def seg(core, body):
        return Segment(core, 0, 10, [], parse_csv(body.decode(), core))

    store.replace_segment("demo", "0", seg("0", CORE0))
    store.replace_segment("demo", "1", seg("1", CORE1))

    with store.snapshot("demo") as snap:
        fp_before = snap.event_fingerprint()
        coverage = snap.coverage_segments()
        # A writer commits a brand-new header-only excerpt mid-query.
        store.replace_segment("demo", "0", Segment("0", 5, 6, [], []))
        fp_during = snap.event_fingerprint()
        coverage_during = snap.coverage_segments()
        # The open read transaction still sees the old committed set.
        assert fp_during == fp_before
        assert len(coverage_during) == len(coverage) == 2
    # A fresh snapshot sees the new committed set.
    with store.snapshot("demo") as snap:
        assert len(snap.coverage_segments()) == 3
