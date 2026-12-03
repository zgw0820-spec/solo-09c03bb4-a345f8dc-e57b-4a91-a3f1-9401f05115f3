"""FastAPI app: upload ftrace excerpts and query thread wait intervals."""

from __future__ import annotations

import os
from pathlib import Path

from fastapi import FastAPI, File, Form, HTTPException, Request, UploadFile
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from .analysis import candidate_cut_ins
from .ftrace import CORE_LABELS, CsvError, Segment, parse_csv, parse_gaps
from .querycache import QueryCache, run_wait_query
from .store import Store

BASE = Path(__file__).resolve().parent


def create_app(db_path: str | None = None) -> FastAPI:
    store = Store(db_path or os.environ.get("DB_PATH", str(BASE.parent / "data" / "waits.db")))
    app = FastAPI(title="Thread Wait Inspector")
    app.state.store = store
    # Process-local LRU (max 128 query decisions); see app/querycache.py.
    app.state.query_cache = QueryCache()
    templates = Jinja2Templates(directory=str(BASE / "templates"))
    app.mount("/static", StaticFiles(directory=str(BASE / "static")), name="static")

    def _capture(capture_id: str) -> str:
        info = store.get_capture(capture_id)
        if info is None:
            raise HTTPException(status_code=404, detail=f"unknown capture {capture_id!r}")
        return capture_id

    def _check_core(core: str) -> str:
        core = core.strip()
        if core not in CORE_LABELS:
            raise HTTPException(status_code=422, detail=f"core must be one of {CORE_LABELS}")
        return core

    @app.get("/", response_class=HTMLResponse)
    def index(request: Request, capture: str = "demo"):
        if store.get_capture(capture) is None:
            store.ensure_capture(capture, capture)
        return templates.TemplateResponse(
            request, "index.html", {"capture": capture, "cores": CORE_LABELS}
        )

    @app.post("/api/captures/{capture_id}/segments")
    async def upload_segment(
        capture_id: str,
        core: str = Form(...),
        covered_start: float = Form(...),
        covered_end: float = Form(...),
        gaps: str = Form(""),
        file: UploadFile = File(...),
    ):
        core = _check_core(core)
        if not covered_start < covered_end:
            raise HTTPException(status_code=422, detail="covered_start must be < covered_end")
        try:
            gap_list = parse_gaps(gaps)
        except CsvError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        for g in gap_list:
            if g.end < covered_start or g.start > covered_end:
                raise HTTPException(
                    status_code=422,
                    detail=f"gap {g.start}-{g.end} lies outside covered range",
                )
        raw = await file.read()
        try:
            records = parse_csv(raw.decode("utf-8-sig"), core)
        except (UnicodeDecodeError, CsvError) as exc:
            raise HTTPException(status_code=422, detail=f"CSV rejected: {exc}") from exc
        store.ensure_capture(capture_id, capture_id)
        segment = Segment(
            core=core,
            covered_start=covered_start,
            covered_end=covered_end,
            gaps=gap_list,
            records=records,
        )
        new_id = store.replace_segment(capture_id, core, segment)
        return {
            "ok": True,
            "capture": capture_id,
            "core": core,
            "segment_id": new_id,
            "records": len(records),
            "covered_start": covered_start,
            "covered_end": covered_end,
            "gaps": [[g.start, g.end] for g in gap_list],
        }

    @app.get("/api/captures/{capture_id}/segments")
    def list_segments(capture_id: str):
        _capture(capture_id)
        return {"capture": capture_id, "segments": store.segment_summary(capture_id)}

    @app.get("/api/captures/{capture_id}/threads")
    def list_threads(capture_id: str):
        _capture(capture_id)
        segments = store.all_segments(capture_id)
        seen: dict[tuple[str, int | None], dict] = {}
        for s in segments:
            for r in s.records:
                entries = [(r.task, r.pid)]
                if r.event == "switch" and r.next_task:
                    entries.append((r.next_task, r.next_pid))
                for name, pid in entries:
                    if not name:
                        continue
                    key = (name, pid)
                    item = seen.setdefault(
                        key,
                        {"thread": name, "pid": pid, "wake_count": 0, "switch_in_count": 0},
                    )
                    if r.event == "wakeup" and name == r.task:
                        item["wake_count"] += 1
                    if r.event == "switch" and name == r.next_task:
                        item["switch_in_count"] += 1
        threads = sorted(seen.values(), key=lambda t: (t["thread"], t["pid"] if t["pid"] is not None else -1))
        return {"capture": capture_id, "threads": threads}

    @app.get("/api/captures/{capture_id}/cut-ins")
    def cut_ins(capture_id: str, thread: str, pid: int | None = None):
        _capture(capture_id)
        return {"cut_ins": candidate_cut_ins(thread, pid, store.all_segments(capture_id))}
    @app.get("/api/captures/{capture_id}/waits")
    def waits(capture_id: str, thread: str, ts: float, pid: int | None = None):
        _capture(capture_id)
        try:
            result = run_wait_query(
                app.state.store, app.state.query_cache, capture_id, thread, pid, ts
            )
        except Exception as exc:  # analysis must never 500 on odd data
            return JSONResponse(status_code=422, content={"detail": f"analysis failed: {exc}"})
        return result.as_dict()

    return app


app = create_app()
