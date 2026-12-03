"""SQLite storage with atomic segment replacement.

Each upload's CSV excerpt is stored as one ``segment`` row, scoped to a
capture (one dual-core ftrace session). Re-uploading the *same* core and same
covered range is a full replacement: the old row is retired in the same
transaction that inserts the new one. Uploading a *different* range (e.g. to
fill a dropped-record gap) adds a new row; readers union the coverage and
de-duplicate identical records, so a patch heals the hole without discarding
the rest of the older excerpt.

Queries read the currently active set on their own connection under WAL, so
old results remain servable while a replacement is being written. A failed
write rolls back inside ``BEGIN IMMEDIATE`` and leaves the old set untouched.
"""

from __future__ import annotations

import json
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

from .ftrace import Interval, Record, Segment

SCHEMA = """
CREATE TABLE IF NOT EXISTS capture (
    id TEXT PRIMARY KEY,
    label TEXT NOT NULL,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS segment (
    id TEXT PRIMARY KEY,
    capture_id TEXT NOT NULL,
    core TEXT NOT NULL,
    covered_start REAL NOT NULL,
    covered_end REAL NOT NULL,
    gaps_json TEXT NOT NULL,
    records_json TEXT NOT NULL,
    uploaded_at REAL NOT NULL,
    active INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS segment_active ON segment(capture_id, core, active, covered_start);
"""

SEG_COLS = "core, covered_start, covered_end, gaps_json, records_json"


def _open(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(path, timeout=10.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=10000")
    return conn


class Store:
    def __init__(self, path: str | Path):
        self.path = str(path)
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._write_lock = threading.Lock()
        conn = _open(self.path)
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=FULL")
            conn.executescript(SCHEMA)
        finally:
            conn.close()

    @contextmanager
    def _read(self) -> Iterator[sqlite3.Connection]:
        conn = _open(self.path)
        try:
            yield conn
        finally:
            conn.close()

    @contextmanager
    def _write(self) -> Iterator[sqlite3.Connection]:
        with self._write_lock:
            conn = _open(self.path)
            try:
                conn.execute("BEGIN IMMEDIATE")
                yield conn
                conn.execute("COMMIT")
            except Exception:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    # ---- capture metadata -------------------------------------------------

    def ensure_capture(self, capture_id: str, label: str = "") -> None:
        with self._write() as conn:
            conn.execute(
                "INSERT OR IGNORE INTO capture(id, label, created_at) VALUES (?, ?, ?)",
                (capture_id, label or capture_id, time.time()),
            )

    def get_capture(self, capture_id: str) -> dict | None:
        with self._read() as conn:
            row = conn.execute("SELECT * FROM capture WHERE id=?", (capture_id,)).fetchone()
        return dict(row) if row else None

    # ---- reads ------------------------------------------------------------

    def _rows(self, capture_id: str, core: str | None = None) -> list[sqlite3.Row]:
        sql = f"SELECT {SEG_COLS} FROM segment WHERE capture_id=? AND active=1"
        args: list = [capture_id]
        if core is not None:
            sql += " AND core=?"
            args.append(core)
        sql += " ORDER BY core, covered_start"
        with self._read() as conn:
            return conn.execute(sql, args).fetchall()

    def segments_for_core(self, capture_id: str, core: str) -> list[Segment]:
        return [self._row_to_segment(r) for r in self._rows(capture_id, core)]

    def all_segments(self, capture_id: str) -> list[Segment]:
        return [self._row_to_segment(r) for r in self._rows(capture_id)]

    def segment_summary(self, capture_id: str) -> list[dict]:
        with self._read() as conn:
            rows = conn.execute(
                f"SELECT {SEG_COLS}, uploaded_at, id FROM segment "
                "WHERE capture_id=? AND active=1 ORDER BY core, covered_start",
                (capture_id,),
            ).fetchall()
        return [
            {
                "id": r["id"],
                "core": r["core"],
                "covered_start": r["covered_start"],
                "covered_end": r["covered_end"],
                "gaps": json.loads(r["gaps_json"]),
                "uploaded_at": r["uploaded_at"],
            }
            for r in rows
        ]

    @staticmethod
    def _row_to_segment(row: sqlite3.Row) -> Segment:
        gaps = [Interval(g[0], g[1]) for g in json.loads(row["gaps_json"])]
        records = [Record(**rec) for rec in json.loads(row["records_json"])]
        return Segment(
            core=row["core"],
            covered_start=row["covered_start"],
            covered_end=row["covered_end"],
            gaps=gaps,
            records=records,
        )

    # ---- writes -----------------------------------------------------------

    def replace_segment(self, capture_id: str, core: str, segment: Segment) -> str:
        """Atomically install one excerpt.

        Retires only rows with the identical (capture, core, start, end); other
        overlapping ranges stay active and are unioned at read time. The
        insert and the retirements share one BEGIN IMMEDIATE transaction, so
        a failure leaves the previous active set exactly as it was and readers
        on separate WAL connections keep serving the old snapshot until commit.
        """
        if segment.core != core:
            raise ValueError(f"segment core {segment.core!r} != upload core {core!r}")
        new_id = uuid.uuid4().hex
        gaps_json = json.dumps([[g.start, g.end] for g in segment.gaps])
        records_json = json.dumps(
            [
                {
                    "cpu": r.cpu,
                    "ts": r.ts,
                    "task": r.task,
                    "pid": r.pid,
                    "event": r.event,
                    "prev_state": r.prev_state,
                    "next_task": r.next_task,
                    "next_pid": r.next_pid,
                }
                for r in segment.records
            ]
        )
        with self._write() as conn:
            conn.execute(
                "INSERT INTO segment(id, capture_id, core, covered_start, covered_end, gaps_json, "
                "records_json, uploaded_at, active) VALUES (?,?,?,?,?,?,?,?,1)",
                (
                    new_id,
                    capture_id,
                    core,
                    segment.covered_start,
                    segment.covered_end,
                    gaps_json,
                    records_json,
                    time.time(),
                ),
            )
            conn.execute(
                "UPDATE segment SET active=0 WHERE capture_id=? AND core=? AND active=1 "
                "AND covered_start=? AND covered_end=? AND id<>?",
                (capture_id, core, segment.covered_start, segment.covered_end, new_id),
            )
        return new_id

    def reset(self) -> None:
        """Drop all rows (test/tooling helper)."""
        with self._write() as conn:
            conn.execute("DELETE FROM segment")
            conn.execute("DELETE FROM capture")
