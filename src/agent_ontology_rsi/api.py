"""HTTP surface for the Demo: same-origin JSON plus the streaming run contract.

The interface a client must know is documented in ``docs/architecture.md``; this
module only maps it.  ``/api/runs`` validates the question before any bytes are
streamed so an invalid request yields ordinary JSON, and the stream itself is
unbuffered so the browser receives frames in batches as the run progresses.
"""

from __future__ import annotations

import json
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

import psycopg
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse

from .contracts import DemoQuestion, RunFrame, RunRequest, Trajectory
from .experience import corpus_path, read_experience
from .harness import RunHarness, UnknownQuestion
from .online import generate_demo_trace
from .runtime import DEMO_VERSION, Settings
from .store import RuntimeData, StoreUnavailable, build_store
from .telemetry import Observability

SSE_HEADERS = {
    "Cache-Control": "no-cache",
    "Connection": "keep-alive",
    "X-Accel-Buffering": "no",
}


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = Settings.from_env()
    store = build_store(settings)
    observability = Observability.install(
        enabled=settings.observability_enabled,
        endpoint=settings.otel_endpoint,
        service_name=settings.service_name,
        spool=store.spool_observation,
    )
    app.state.settings = settings
    app.state.store = store
    app.state.observability = observability
    app.state.harness = RunHarness(settings=settings, store=store, observability=observability)
    try:
        yield
    finally:
        observability.shutdown()


app = FastAPI(title="Agent Ontology RSI Demo", lifespan=lifespan)


def _store(request: Request) -> RuntimeData:
    return request.app.state.store


@app.get("/api/health")
def health() -> dict[str, str]:
    database_url = Settings.from_env().database_url
    try:
        with psycopg.connect(database_url, connect_timeout=2) as connection:
            connection.execute("SELECT 1")
    except psycopg.Error as error:
        raise HTTPException(status_code=503, detail="Database unavailable") from error
    return {"status": "ready"}


@app.get("/api/demo/trace", response_model=Trajectory)
def demo_trace() -> Trajectory:
    return generate_demo_trace()


@app.get("/api/demo/questions", response_model=list[DemoQuestion])
def demo_questions(request: Request) -> list[DemoQuestion]:
    return _store(request).questions()


@app.post("/api/runs")
async def run(request: Request, payload: RunRequest) -> Any:
    question = _store(request).question(payload.question_id)
    if question is None:
        raise HTTPException(status_code=404, detail=f"unknown question {payload.question_id!r}")

    harness: RunHarness = request.app.state.harness

    async def frames() -> AsyncIterator[str]:
        try:
            async for frame in harness.stream(payload.question_id):
                yield _sse(frame)
        except Exception as error:  # the stream already started: report, never raise
            message = error if isinstance(error, UnknownQuestion) else f"{type(error).__name__}: {error}"
            yield _sse(RunFrame(name="run_error", data={"message": str(message)}))

    return StreamingResponse(frames(), media_type="text/event-stream", headers=SSE_HEADERS)


@app.get("/api/traces/{trace_id}")
def trace(request: Request, trace_id: str) -> dict[str, Any]:
    document = _store(request).trace(trace_id)
    if document is None:
        raise HTTPException(status_code=404, detail=f"trace {trace_id!r} not found")
    return document


@app.get("/api/demo/quarantine")
def quarantine(request: Request, limit: int = 20) -> list[dict[str, Any]]:
    """Rows rejected by the trajectory contract, newest first."""
    return [entry.model_dump() for entry in _store(request).quarantined(limit)]


@app.get("/api/demo/spool")
def spool(request: Request, limit: int = 20) -> dict[str, Any]:
    """Observability batches waiting for offline compensation."""
    store = _store(request)
    pending = store.pending_observations(limit)
    return {
        "endpoint": request.app.state.settings.otel_endpoint,
        "observability_enabled": request.app.state.observability.enabled,
        "pending": len(pending),
        "batches": [entry.model_dump() for entry in pending],
    }


@app.get("/api/demo/experience")
def experience(request: Request, limit: int = 10) -> dict[str, Any]:
    """The newest desensitized corpus records written by the offline funnel."""
    settings = request.app.state.settings
    return {
        "path": str(corpus_path(settings.experience_dir)),
        "records": read_experience(settings.experience_dir, limit),
    }


@app.get("/api/demo/stats")
def stats(request: Request) -> dict[str, Any]:
    return {
        "store": _store(request).stats(),
        "observability": request.app.state.observability.counters(),
        "demo_version": DEMO_VERSION,
    }


def _sse(frame: RunFrame) -> str:
    body = json.dumps(frame.data, ensure_ascii=False, separators=(",", ":"))
    return f"event: {frame.name}\ndata: {body}\n\n"


@app.exception_handler(StoreUnavailable)
async def store_unavailable(_: Request, error: StoreUnavailable) -> JSONResponse:
    return JSONResponse(status_code=503, content={"detail": str(error)})
