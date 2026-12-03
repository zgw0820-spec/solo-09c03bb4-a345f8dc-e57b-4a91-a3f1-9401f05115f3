"""End-to-end proof that the shipped samples behave as the README claims."""

from __future__ import annotations

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.main import create_app

SAMPLES = Path(__file__).resolve().parent.parent / "samples"


@pytest.fixture()
def client(tmp_path):
    app = create_app(str(tmp_path / "s.db"))
    with TestClient(app) as c:
        yield c


def up(c, core, start, end, name, gaps=""):
    body = (SAMPLES / name).read_bytes()
    return c.post(
        "/api/captures/demo/segments",
        data={"core": str(core), "covered_start": str(start), "covered_end": str(end), "gaps": gaps},
        files={"file": (name, body, "text/csv")},
    )


def wait(c, ts="5.3"):
    return c.get("/api/captures/demo/waits", params={"thread": "worker", "pid": 4242, "ts": ts}).json()


def test_samples_full_is_timed(client):
    assert up(client, 0, 0, 8, "core0_full.csv").status_code == 200
    assert up(client, 1, 0, 8, "core1_full.csv").status_code == 200
    w = wait(client)
    assert w["status"] == "timed"
    assert w["start_ts"] == 0.7
    assert w["start_reason"] == "first-wakeup"
    assert w["wake_core"] == "1"
    assert w["target_core"] == "1"
    assert w["duration_ms"] == pytest.approx(4600.0)


def test_samples_patch_heals_hole(client):
    up(client, 0, 0, 8, "core0_full.csv")
    up(client, 1, 0, 8, "core1_full.csv", gaps="2.1-3.2")
    assert wait(client)["status"] == "needs_review"
    assert wait(client)["review_reason"] == "lost-records"
    assert up(client, 1, 2.1, 3.2, "core1_patch_2.1-3.2.csv").status_code == 200
    assert wait(client)["status"] == "timed"
    assert wait(client)["duration_ms"] == pytest.approx(4600.0)


def test_samples_full_replacement_heals_hole(client):
    up(client, 0, 0, 8, "core0_full.csv")
    up(client, 1, 0, 8, "core1_full.csv", gaps="2.1-3.2")
    assert wait(client)["status"] == "needs_review"
    assert up(client, 1, 0, 8, "core1_replacement.csv").status_code == 200
    segs = client.get("/api/captures/demo/segments").json()["segments"]
    core1 = [s for s in segs if s["core"] == "1"]
    assert len(core1) == 1 and core1[0]["gaps"] == []
    assert wait(client)["status"] == "timed"


def test_bad_csv_keeps_old_result(client):
    up(client, 0, 0, 8, "core0_full.csv")
    up(client, 1, 0, 8, "core1_full.csv")
    before = wait(client)
    bad = client.post(
        "/api/captures/demo/segments",
        data={"core": "1", "covered_start": "0", "covered_end": "8", "gaps": ""},
        files={"file": ("bad.csv", b"cpu,ts,task,pid,event\n1,1.0,x,1,sched_wakeup", "text/csv")},
    )
    assert bad.status_code == 422
    assert wait(client) == before
