"""Process-local LRU cache for wait-query event decisions.

Duty operators often re-check the same thread and cut-in time after filling a
missing span with a header-only CSV. The expensive part of a wait query is
re-reading and re-walking the scheduling events from SQLite; the coverage
union is cheap and must always be recomputed from the latest two-core state.

So only the output of :func:`app.analysis.determine_events` is cached, keyed by
the query tuple and by the *event fingerprint* of the snapshot that produced
it (the ids of active excerpts that actually carry events):

* a new header-only excerpt, or a header-only excerpt replacing another
  header-only excerpt, does not change the fingerprint -> the cached cut-in /
  start decision is reused and only coverage is re-evaluated;
* an excerpt carrying events is added, replaced or retired -> the fingerprint
  changes and the decision is re-proven from the new committed event set.
  Identical events still present in another valid excerpt are de-duplicated at
  analysis time, i.e. remain one event.

At most 128 query decisions are retained per process (LRU eviction). The cache
is in-process only; old SQLite data volumes keep working unchanged.
"""

from __future__ import annotations

import threading
from collections import OrderedDict
from dataclasses import dataclass

from .analysis import EventDecision, build_wait, determine_events
from .store import Snapshot, Store

MAX_ENTRIES = 128


@dataclass(frozen=True)
class _CacheKey:
    capture_id: str
    thread: str
    pid: int | None
    target_ts: float
    fingerprint: tuple[str, ...]


class QueryCache:
    def __init__(self, max_entries: int = MAX_ENTRIES):
        self._max = max_entries
        self._entries: OrderedDict[_CacheKey, EventDecision] = OrderedDict()
        self._lock = threading.Lock()
        self.hits = 0
        self.misses = 0
        self.evictions = 0

    def get(self, key: _CacheKey) -> EventDecision | None:
        with self._lock:
            decision = self._entries.get(key)
            if decision is None:
                self.misses += 1
                return None
            self._entries.move_to_end(key)
            self.hits += 1
            return decision

    def put(self, key: _CacheKey, decision: EventDecision) -> None:
        with self._lock:
            if key in self._entries:
                self._entries.move_to_end(key)
            self._entries[key] = decision
            while len(self._entries) > self._max:
                self._entries.popitem(last=False)
                self.evictions += 1

    def __len__(self) -> int:
        with self._lock:
            return len(self._entries)

    def stats(self) -> dict:
        with self._lock:
            return {
                "entries": len(self._entries),
                "max_entries": self._max,
                "hits": self.hits,
                "misses": self.misses,
                "evictions": self.evictions,
            }

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()
            self.hits = self.misses = self.evictions = 0


def run_wait_query(
    store: Store,
    cache: QueryCache,
    capture_id: str,
    thread: str,
    pid: int | None,
    target_ts: float,
):
    """Serve one wait query against a single committed snapshot.

    Coverage and events are both read through one :class:`Snapshot`, so the
    answer always reflects one committed data set; uploads committing
    concurrently neither block nor splice the query.
    """
    with store.snapshot(capture_id) as snap:
        fingerprint = snap.event_fingerprint()
        key = _CacheKey(capture_id, thread, pid, target_ts, fingerprint)
        decision = cache.get(key)
        if decision is None:
            # Only a miss touches the records blobs and re-walks events.
            decision = determine_events(thread, pid, target_ts, snap.full_segments())
            cache.put(key, decision)
        # Coverage is always fresh: header-only patches can heal holes without
        # invalidating the cached event decision.
        return build_wait(decision, snap.coverage_segments())
