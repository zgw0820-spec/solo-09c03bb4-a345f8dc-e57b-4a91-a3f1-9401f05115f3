from __future__ import annotations

import csv
import io

from app.ftrace import Coverage, Hole, Interval, Segment, parse_csv, parse_gaps, unique_records


def rec(cpu, ts, task, pid, event, prev_state="", next_task="", next_pid=""):
    return f"{cpu},{ts},{task},{pid},{event},{prev_state},{next_task},{next_pid}"


def csv_text(*lines: str) -> str:
    return "\n".join(
        ["cpu,ts,task,pid,event,prev_state,next_task,next_pid", *lines]
    )


def seg(core, start, end, records, gaps=()):
    return Segment(core=core, covered_start=start, covered_end=end, gaps=list(gaps), records=records)


def make(core, start, end, *lines, gaps=()):
    return seg(core, start, end, parse_csv(csv_text(*lines), core), gaps=gaps)


class TestParse:
    def test_switch_and_wakeup(self):
        recs = parse_csv(csv_text(rec(0, 1.0, "busy", 10, "sched_switch", "S", "idle", 0)), "0")
        assert recs[0].event == "switch"
        assert recs[0].prev_state == "S"
        assert recs[0].next_task == "idle"

    def test_wakeup_on_other_core_is_normalised(self):
        recs = parse_csv(csv_text(rec(1, 1.0, "busy", 10, "sched_waking")), "1")
        assert recs[0].event == "wakeup"
        assert recs[0].next_task is None

    def test_unknown_event_skipped(self):
        recs = parse_csv(csv_text(rec(0, 1.0, "x", 1, "irq")), "0")
        assert recs == []

    def test_wrong_core_rejected(self):
        import pytest

        with pytest.raises(Exception):
            parse_csv(csv_text(rec(1, 1.0, "x", 1, "sched_wakeup")), "0")

    def test_bad_gaps(self):
        assert parse_gaps("1.0-2.0, 4-5") == [Interval(1.0, 2.0), Interval(4.0, 5.0)]
        assert parse_gaps("") == []
        import pytest

        with pytest.raises(Exception):
            parse_gaps("2-1")


class TestCoverage:
    def test_adjacent_segments_merge(self):
        cov = Coverage.from_segments([seg("0", 0, 2, []), seg("0", 2, 4, [])])
        assert cov.covered == [Interval(0, 4)]
        assert cov.holes == []

    def test_hole_between_segments(self):
        cov = Coverage.from_segments([seg("0", 0, 2, []), seg("0", 3, 4, [])])
        assert cov.holes == [Hole(2, 3, "missing-coverage")]

    def test_declared_gap_is_lost_records(self):
        cov = Coverage.from_segments([seg("0", 0, 4, [], gaps=[Interval(1, 2)])])
        assert cov.covered == [Interval(0, 1), Interval(2, 4)]
        assert cov.holes[0].reason == "lost-records"

    def test_patch_heals_gap(self):
        original = seg("0", 0, 4, [], gaps=[Interval(1, 2)])
        patch = seg("0", 1, 2, [])
        cov = Coverage.from_segments([original, patch])
        assert cov.covered == [Interval(0, 4)]
        assert cov.holes == []

    def test_no_segments(self):
        cov = Coverage.from_segments([])
        assert cov.covered == [] and not cov.has_segments

    def test_duplicate_records_deduped(self):
        a = make("0", 0, 4, rec(0, 1.0, "t", 1, "sched_wakeup"))
        b = make("0", 1, 2, rec(0, 1.0, "t", 1, "sched_wakeup"))
        assert len(unique_records([a, b])) == 1
