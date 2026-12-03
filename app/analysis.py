"""Wait-interval analysis over stored dual-core segments.

Given a thread and a target switch-in time, walk backwards through the
thread's history:

* If it was switched out while still runnable, the wait starts at that
  switch-out (R state means it *could* have run but was not picked).
* Otherwise it slept; the wait starts at the first wakeup after it slept.
  A wakeup on another core still counts as the start, and that core is
  reported.

A wait is only timed when every captured core is evidenced for the whole
span; any coverage hole or dropped-record gap overlapping it makes that wait
``needs_review`` with no duration. Waits with complete evidence are still
timed even when other waits elsewhere need review, because a missing span on
one core only taints waits it intersects.
"""

from __future__ import annotations

from dataclasses import dataclass

from .ftrace import CORE_LABELS, Coverage, Record, Segment, sort_records, unique_records

RUNNABLE = {"R", "R+"}


@dataclass
class Wait:
    thread: str
    pid: int | None
    start_ts: float | None
    end_ts: float
    duration_ms: float | None
    start_reason: str  # "switch-out-runnable" | "first-wakeup" | "none"
    wake_core: str | None
    target_core: str
    status: str  # "timed" | "needs_review"
    review_reason: str | None
    evidence: dict | None = None

    def as_dict(self) -> dict:
        return {
            "thread": self.thread,
            "pid": self.pid,
            "start_ts": self.start_ts,
            "end_ts": self.end_ts,
            "duration_ms": None if self.duration_ms is None else round(self.duration_ms, 3),
            "start_reason": self.start_reason,
            "wake_core": self.wake_core,
            "target_core": self.target_core,
            "status": self.status,
            "review_reason": self.review_reason,
            "evidence": self.evidence,
        }


def _core_coverage(segments: list[Segment]) -> dict[str, Coverage]:
    return {c: Coverage.from_segments(s for s in segments if s.core == c) for c in CORE_LABELS}


def analyze(
    thread: str,
    pid: int | None,
    target_ts: float,
    segments: list[Segment],
) -> Wait:
    """Timing query for the thread's last switch-in at or before ``target_ts``."""
    relevant = [
        r
        for r in unique_records(segments)
        if (r.task == thread and (pid is None or r.pid == pid))
        or (r.event == "switch" and r.next_task == thread and (pid is None or r.next_pid in (None, pid)))
    ]
    recs = sort_records(relevant)

    cut_in: Record | None = None
    for r in recs:
        if r.event == "switch" and r.next_task == thread and r.ts <= target_ts:
            cut_in = r  # records are ascending, so this ends at the latest one
    if cut_in is None:
        return Wait(
            thread, pid, None, target_ts, None, "none", None, "?",
            "needs_review", "no-switch-in-evidence",
        )
    core = str(cut_in.cpu)

    prev_switch: Record | None = None
    for r in recs:
        if r.event == "switch" and r.task == thread and (pid is None or r.pid == pid) and r.ts < cut_in.ts:
            prev_switch = r

    wake: Record | None = None
    for r in recs:
        if (
            r.event == "wakeup"
            and r.task == thread
            and (pid is None or r.pid == pid)
            and r.ts <= cut_in.ts
            and (prev_switch is None or r.ts >= prev_switch.ts)
        ):
            wake = r
            break  # ascending order: the first eligible wakeup is the start

    start_ts: float | None = None
    reason = "none"
    wake_core: str | None = None
    if prev_switch is not None and (prev_switch.prev_state or "").strip() in RUNNABLE:
        start_ts = prev_switch.ts
        reason = "switch-out-runnable"
    elif wake is not None:
        start_ts = wake.ts
        reason = "first-wakeup"
        wake_core = str(wake.cpu)

    if start_ts is None:
        return Wait(
            thread, pid, None, cut_in.ts, None, reason, wake_core, core, "needs_review", "no-start-evidence"
        )

    cov = _core_coverage(segments)
    review: str | None = None
    for c, ch in cov.items():
        if not ch.has_segments:
            review = review or "no-channel-evidence"
            continue
        if not ch.covers(start_ts, cut_in.ts):
            hole = ch.hole_overlapping(start_ts, cut_in.ts)
            review = review or (hole.reason if hole else "missing-coverage")

    evidence = {
        "cores": {c: ch.as_dict() for c, ch in cov.items()},
        "span": {"start": start_ts, "end": cut_in.ts},
    }
    if review is not None:
        return Wait(
            thread, pid, start_ts, cut_in.ts, None, reason, wake_core, core, "needs_review", review, evidence
        )
    return Wait(
        thread, pid, start_ts, cut_in.ts, (cut_in.ts - start_ts) * 1000.0, reason, wake_core, core, "timed", None, evidence
    )


def candidate_cut_ins(thread: str, pid: int | None, segments: list[Segment]) -> list[dict]:
    """Switch-ins of a thread, newest first, for the UI picker."""
    out: list[dict] = []
    for r in unique_records(segments):
        if r.event == "switch" and r.next_task == thread and (pid is None or r.next_pid in (None, pid)):
            out.append(
                {
                    "ts": r.ts,
                    "core": str(r.cpu),
                    "from_thread": r.task,
                    "from_pid": r.pid,
                }
            )
    out.sort(key=lambda d: (d["ts"], d["core"]), reverse=True)
    return out
