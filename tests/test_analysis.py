from __future__ import annotations

import pytest

from app.analysis import analyze, candidate_cut_ins
from app.ftrace import Interval, parse_csv


def rec(cpu, ts, task, pid, event, prev_state="", next_task="", next_pid=""):
    return f"{cpu},{ts},{task},{pid},{event},{prev_state},{next_task},{next_pid}"


def csv_text(*lines):
    return "\n".join(["cpu,ts,task,pid,event,prev_state,next_task,next_pid", *lines])


def seg(core, start, end, *lines, gaps=()):
    from app.ftrace import Segment

    return Segment(core=core, covered_start=start, covered_end=end, gaps=list(gaps), records=parse_csv(csv_text(*lines), core))


def both_cores(start=0.0, end=10.0, core1_lines=()):
    return [seg("0", start, end), seg("1", start, end, *core1_lines)]


def test_switch_out_runnable_starts_at_switch_out():
    segs = [
        seg("0", 0, 10,
            rec(0, 1.0, "app", 7, "sched_switch", "R", "idle", 0),
            rec(0, 3.5, "idle", 0, "sched_switch", "R", "app", 7)),
        seg("1", 0, 10),
    ]
    w = analyze("app", 7, 3.5, segs)
    assert w.status == "timed"
    assert w.start_ts == 1.0
    assert w.start_reason == "switch-out-runnable"
    assert w.duration_ms == pytest.approx(2500.0)
    assert w.target_core == "0"


def test_sleep_then_first_wakeup_on_other_core():
    segs = [
        seg("0", 0, 10,
            rec(0, 1.0, "app", 7, "sched_switch", "S", "idle", 0),
            rec(0, 6.0, "idle", 0, "sched_switch", "R", "app", 7)),
        seg("1", 0, 10,
            rec(1, 2.0, "app", 7, "sched_wakeup")),
    ]
    w = analyze("app", 7, 6.0, segs)
    assert w.status == "timed"
    assert w.start_ts == 2.0
    assert w.start_reason == "first-wakeup"
    assert w.wake_core == "1"
    assert w.duration_ms == pytest.approx(4000.0)
    assert w.target_core == "0"


def test_first_wakeup_ignores_later_wakeups():
    segs = [
        seg("0", 0, 10,
            rec(0, 1.0, "app", 7, "sched_switch", "S", "idle", 0),
            rec(0, 6.0, "idle", 0, "sched_switch", "R", "app", 7)),
        seg("1", 0, 10,
            rec(1, 2.0, "app", 7, "sched_wakeup"),
            rec(1, 4.0, "app", 7, "sched_wakeup")),
    ]
    assert analyze("app", 7, 6.0, segs).start_ts == 2.0


def test_missing_coverage_marks_review_but_not_others():
    segs = [
        seg("0", 0, 10,
            rec(0, 1.0, "app", 7, "sched_switch", "R", "idle", 0),
            rec(0, 5.0, "idle", 0, "sched_switch", "R", "app", 7),
            rec(0, 7.0, "other", 9, "sched_switch", "R", "idle", 0),
            rec(0, 8.0, "idle", 0, "sched_switch", "R", "other", 9)),
        # core 1 only covers 4..10, so the 1..5 wait is tainted, 7..8 is not
        seg("1", 4, 10),
    ]
    w1 = analyze("app", 7, 5.0, segs)
    assert w1.status == "needs_review"
    assert w1.review_reason == "missing-coverage"
    assert w1.duration_ms is None
    w2 = analyze("other", 9, 8.0, segs)
    assert w2.status == "timed"
    assert w2.duration_ms == pytest.approx(1000.0)


def test_lost_records_marks_review():
    segs = [
        seg("0", 0, 10,
            rec(0, 1.0, "app", 7, "sched_switch", "R", "idle", 0),
            rec(0, 5.0, "idle", 0, "sched_switch", "R", "app", 7)),
        seg("1", 0, 10, gaps=[Interval(2, 4)]),
    ]
    w = analyze("app", 7, 5.0, segs)
    assert w.status == "needs_review"
    assert w.review_reason == "lost-records"


def test_gap_outside_wait_does_not_taint():
    segs = [
        seg("0", 0, 10,
            rec(0, 1.0, "app", 7, "sched_switch", "R", "idle", 0),
            rec(0, 5.0, "idle", 0, "sched_switch", "R", "app", 7)),
        seg("1", 0, 10, gaps=[Interval(6, 8)]),
    ]
    w = analyze("app", 7, 5.0, segs)
    assert w.status == "timed"


def test_patch_upload_heals_review():
    original = [
        seg("0", 0, 10,
            rec(0, 1.0, "app", 7, "sched_switch", "S", "idle", 0),
            rec(0, 6.0, "idle", 0, "sched_switch", "R", "app", 7)),
        seg("1", 0, 10, gaps=[Interval(2, 4)]),
    ]
    before = analyze("app", 7, 6.0, original)
    assert before.status == "needs_review"
    patched = original + [seg("1", 2, 4, rec(1, 2.0, "app", 7, "sched_wakeup"))]
    after = analyze("app", 7, 6.0, patched)
    assert after.status == "timed"
    assert after.start_ts == 2.0


def test_no_channel_evidence():
    segs = [seg("0", 0, 10, rec(0, 1.0, "app", 7, "sched_switch", "R", "idle", 0),
               rec(0, 5.0, "idle", 0, "sched_switch", "R", "app", 7))]
    w = analyze("app", 7, 5.0, segs)
    assert w.status == "needs_review"
    assert w.review_reason == "no-channel-evidence"


def test_wakeup_with_no_start_evidence():
    # thread sleeps, no wakeup record anywhere, never switched out runnable
    segs = both_cores()
    w = analyze("ghost", 42, 3.0, segs)
    assert w.status == "needs_review"
    assert w.review_reason == "no-switch-in-evidence"


def test_cut_in_target_is_latest_not_earliest():
    segs = [
        seg("0", 0, 10,
            rec(0, 1.0, "app", 7, "sched_switch", "R", "idle", 0),
            rec(0, 2.0, "idle", 0, "sched_switch", "R", "app", 7),
            rec(0, 4.0, "app", 7, "sched_switch", "R", "idle", 0),
            rec(0, 6.0, "idle", 0, "sched_switch", "R", "app", 7)),
        seg("1", 0, 10),
    ]
    w = analyze("app", 7, 6.0, segs)
    assert w.start_ts == 4.0
    assert w.duration_ms == pytest.approx(2000.0)


def test_cut_in_core_reported():
    segs = [
        seg("0", 0, 10),
        seg("1", 0, 10, rec(1, 2.0, "idle", 0, "sched_switch", "R", "app", 7)),
    ]
    w = analyze("app", 7, 2.0, segs)
    assert w.target_core == "1"


def test_runner_switch_out_state_uppercased_state_variants():
    segs = [
        seg("0", 0, 10,
            rec(0, 1.0, "app", 7, "sched_switch", "R+", "idle", 0),
            rec(0, 3.0, "idle", 0, "sched_switch", "R", "app", 7)),
        seg("1", 0, 10),
    ]
    assert analyze("app", 7, 3.0, segs).start_ts == 1.0


def test_wakeup_and_cut_in_same_instant_is_zero_wait():
    segs = [
        seg("0", 0, 3, rec(0, 1.0, "idle", 0, "sched_switch", "R", "app", 7)),
        seg("1", 0, 3, rec(1, 1.0, "app", 7, "sched_wakeup")),
    ]
    w = analyze("app", 7, 1.0, segs)
    assert w.status == "timed"
    assert w.start_reason == "first-wakeup"
    assert w.duration_ms == pytest.approx(0.0)


def test_candidate_cut_ins_newest_first():
    segs = [
        seg("0", 0, 10,
            rec(0, 2.0, "idle", 0, "sched_switch", "R", "app", 7),
            rec(0, 6.0, "idle", 0, "sched_switch", "R", "app", 7)),
        seg("1", 0, 10, rec(1, 4.0, "other", 1, "sched_switch", "R", "app", 7)),
    ]
    cands = candidate_cut_ins("app", 7, segs)
    assert [c["ts"] for c in cands] == [6.0, 4.0, 2.0]
    assert cands[1]["core"] == "1"
