"""Parsing and interval bookkeeping for dual-core ftrace CSV excerpts.

CSV columns (header row required, exact names, order free):
    cpu,ts,task,pid,event,prev_state,next_task,next_pid

``ts`` is monotonic-clock seconds (float). Records:
    sched_switch: task/pid = switched-out thread; next_task/next_pid = switched-in
                  thread; prev_state = state the old thread entered (e.g. S, R, I).
    sched_wakeup/sched_waking: task/pid = woken thread; prev_state/next_* empty.

An upload carries one core. ``covered_start``/``covered_end`` describe the
unified monotonic-clock span the *excerpt* claims to be complete over.
``gaps`` describe ranges inside it where records were dropped.

Coverage is computed as a union: a span covered by any excerpt counts as
evidence, even if another excerpt declared a gap there. This lets a patch
upload heal a dropped-record hole.
"""

from __future__ import annotations

import csv
import io
from dataclasses import dataclass, field
from typing import Iterable

COLUMNS = ["cpu", "ts", "task", "pid", "event", "prev_state", "next_task", "next_pid"]
RUNNABLE_STATES = {"R", "R+"}
CORE_LABELS = ("0", "1")


class CsvError(ValueError):
    pass


@dataclass(frozen=True)
class Record:
    cpu: int
    ts: float
    task: str
    pid: int
    event: str  # "switch" | "wakeup"
    prev_state: str | None
    next_task: str | None
    next_pid: int | None


@dataclass(frozen=True)
class Interval:
    start: float
    end: float

    def overlaps(self, other_start: float, other_end: float) -> bool:
        return self.start < other_end and other_start < self.end


@dataclass
class Segment:
    """One excerpt for one core."""

    core: str
    covered_start: float
    covered_end: float
    gaps: list[Interval] = field(default_factory=list)
    records: list[Record] = field(default_factory=list)


@dataclass
class Hole:
    """A span with no usable evidence, plus why."""

    start: float
    end: float
    reason: str  # "no-channel-evidence" | "lost-records" | "missing-coverage"


@dataclass
class Coverage:
    """Union of a core's segments, with no-evidence holes."""

    covered: list[Interval]
    holes: list[Hole]

    @classmethod
    def from_segments(cls, segments: Iterable[Segment]) -> "Coverage":
        segs = list(segments)
        if not segs:
            return cls(covered=[], holes=[])
        raw = _merge(sorted((Interval(s.covered_start, s.covered_end) for s in segs), key=lambda i: i.start))
        effective: list[Interval] = []
        for s in segs:
            for iv in _subtract(Interval(s.covered_start, s.covered_end), s.gaps):
                effective.append(iv)
        effective = _merge(sorted(effective, key=lambda i: i.start))
        holes: list[Hole] = []
        for a, b in zip(raw, raw[1:]):
            if a.end < b.start:
                holes.append(Hole(a.end, b.start, "missing-coverage"))
        # gaps in raw coverage that no excerpt fills
        for iv in _subtract_union(raw, effective):
            holes.append(Hole(iv.start, iv.end, "lost-records"))
        return cls(covered=effective, holes=sorted(holes, key=lambda h: h.start))

    @property
    def has_segments(self) -> bool:
        return bool(self.covered) or any(h.reason != "no-channel-evidence" for h in self.holes)

    def hole_overlapping(self, start: float, end: float) -> Hole | None:
        for h in self.holes:
            if h.start < end and start < h.end:
                return h
        return None

    def covers(self, start: float, end: float) -> bool:
        return any(iv.start <= start and iv.end >= end for iv in self.covered)

    def as_dict(self) -> dict:
        return {
            "covered": [{"start": i.start, "end": i.end} for i in self.covered],
            "holes": [{"start": h.start, "end": h.end, "reason": h.reason} for h in self.holes],
        }


def _subtract(span: Interval, gaps: list[Interval]) -> list[Interval]:
    pieces = [span]
    for g in sorted(gaps, key=lambda i: i.start):
        nxt: list[Interval] = []
        for p in pieces:
            if g.end <= p.start or g.start >= p.end:
                nxt.append(p)
                continue
            if g.start > p.start:
                nxt.append(Interval(p.start, g.start))
            if g.end < p.end:
                nxt.append(Interval(g.end, p.end))
        pieces = nxt
    return [p for p in pieces if p.start < p.end]


def _subtract_union(spans: list[Interval], keep: list[Interval]) -> list[Interval]:
    out: list[Interval] = []
    for s in spans:
        for p in _subtract_union_one(s, keep):
            out.append(p)
    return _merge(out)


def _subtract_union_one(span: Interval, keep: list[Interval]) -> list[Interval]:
    pieces = [span]
    for k in keep:
        if k.end <= span.start or k.start >= span.end:
            continue
        nxt: list[Interval] = []
        for p in pieces:
            if k.end <= p.start or k.start >= p.end:
                nxt.append(p)
                continue
            if k.start > p.start:
                nxt.append(Interval(p.start, k.start))
            if k.end < p.end:
                nxt.append(Interval(k.end, p.end))
        pieces = nxt
    return [p for p in pieces if p.start < p.end]


def _merge(intervals: list[Interval]) -> list[Interval]:
    if not intervals:
        return []
    out = [intervals[0]]
    for iv in intervals[1:]:
        last = out[-1]
        if iv.start <= last.end:
            out[-1] = Interval(last.start, max(last.end, iv.end))
        else:
            out.append(iv)
    return out


def unique_records(segments: Iterable[Segment]) -> list[Record]:
    """Records across segments, de-duplicated by identity.

    Patched excerpts can overlap an original excerpt; an identical line seen
    twice is one event.
    """
    seen: set[tuple] = set()
    out: list[Record] = []
    for s in segments:
        for r in s.records:
            key = (r.cpu, r.ts, r.task, r.pid, r.event, r.prev_state, r.next_task, r.next_pid)
            if key in seen:
                continue
            seen.add(key)
            out.append(r)
    return sort_records(out)


def _parse_ts(raw: str) -> float:
    try:
        value = float(raw)
    except ValueError as exc:
        raise CsvError(f"bad timestamp {raw!r}") from exc
    if value != value or value in (float("inf"), float("-inf")):
        raise CsvError(f"non-finite timestamp {raw!r}")
    return value


def _parse_state(raw: str | None) -> str | None:
    if raw is None:
        return None
    raw = raw.strip()
    return raw or None


def parse_csv(text: str, core: str) -> list[Record]:
    """Parse a CSV excerpt belonging to ``core``.

    Unknown events are skipped rather than fatal so a trace tool can include
    extra lines; anything structurally wrong is a hard error.
    """
    if not core:
        raise CsvError("core is required")
    try:
        reader = csv.DictReader(io.StringIO(text))
        if reader.fieldnames is None:
            raise CsvError("missing header row")
        fields = {name.strip() for name in reader.fieldnames if name}
        missing = set(COLUMNS) - fields
        if missing:
            raise CsvError(f"missing columns: {', '.join(sorted(missing))}")
        out: list[Record] = []
        for lineno, row in enumerate(reader, start=2):
            row = {k.strip(): (v or "").strip() for k, v in row.items() if k}
            if not any(row.values()):
                continue
            try:
                cpu = int(row["cpu"])
                ts = _parse_ts(row["ts"])
                pid = int(row["pid"])
            except (KeyError, TypeError, ValueError) as exc:
                raise CsvError(f"row {lineno}: {exc}") from exc
            task = row.get("task", "")
            if cpu < 0:
                raise CsvError(f"row {lineno}: negative cpu")
            if not task:
                raise CsvError(f"row {lineno}: empty task")
            if str(cpu) != core:
                raise CsvError(f"row {lineno}: cpu {cpu} does not match upload core {core}")
            event_raw = row["event"].lower()
            if event_raw in ("sched_switch", "switch"):
                event = "switch"
                next_task = row.get("next_task") or ""
                if not next_task:
                    raise CsvError(f"row {lineno}: sched_switch needs next_task")
                next_raw = row.get("next_pid") or ""
                try:
                    next_pid = int(next_raw) if next_raw else None
                except ValueError as exc:
                    raise CsvError(f"row {lineno}: bad next_pid") from exc
            elif event_raw in ("sched_wakeup", "sched_waking", "wakeup", "waking"):
                event = "wakeup"
                next_task = None
                next_pid = None
            else:
                continue
            out.append(
                Record(
                    cpu=cpu,
                    ts=ts,
                    task=task,
                    pid=pid,
                    event=event,
                    prev_state=_parse_state(row.get("prev_state")),
                    next_task=next_task,
                    next_pid=next_pid,
                )
            )
    except csv.Error as exc:
        raise CsvError(f"malformed CSV: {exc}") from exc
    return out


def parse_gaps(raw: str | None) -> list[Interval]:
    """Parse ``"1.0-2.0,5.0-6.5"`` into intervals. Empty/None means no gaps."""
    if not raw or not raw.strip():
        return []
    out: list[Interval] = []
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        pieces = part.split("-")
        if len(pieces) != 2:
            raise CsvError(f"bad gap {part!r}; expected start-end")
        try:
            start, end = float(pieces[0]), float(pieces[1])
        except ValueError as exc:
            raise CsvError(f"bad gap {part!r}") from exc
        if not start < end:
            raise CsvError(f"bad gap {part!r}; start must be < end")
        out.append(Interval(start, end))
    return out


def sort_records(records: Iterable[Record]) -> list[Record]:
    return sorted(records, key=lambda r: (r.ts, 0 if r.event == "switch" else 1))
