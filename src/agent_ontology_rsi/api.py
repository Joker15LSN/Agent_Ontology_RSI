"""HTTP surface for the Demo: same-origin JSON plus the streaming run contract.

The interface a client must know is documented in ``docs/architecture.md``; this
module only maps it.  ``/api/runs`` validates the question before any bytes are
streamed so an invalid request yields ordinary JSON, and the stream itself is
unbuffered so the browser receives frames in batches as the run progresses.

``/api/evaluations/*`` is the only identity-bearing surface: the server derives
who is calling from the bearer credential, never from a body, and answers only
with the aggregate report the caller's role is entitled to read.
"""

from __future__ import annotations

import asyncio
import json
import time
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

import psycopg
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse

from .contracts import (
    DemoQuestion,
    TERMINAL_EVALUATION_STATUSES,
    EvaluationFrame,
    EvaluationOptions,
    EvaluationOption,
    EvaluationRun,
    EvaluationRunSubmit,
    RunFrame,
    RunRequest,
    Trajectory,
)
from .evaluation.ledger import (
    EVAL_RUN_EVENT,
    AppEvaluationLedger,
    EvalAnchorUnavailable,
    RollingBatchUnavailable,
)
from .experience import corpus_path, read_experience
from .experience_center.contracts import ScopeForbidden
from .experience_center.grants import (
    PUBLIC,
    honoured_trace_visibility,
    publishing_tenant,
    scope_for,
)
from .experience_center.http import router as experience_router
from .experience_center.repository import make_store as make_experience_store
from .harness import RunHarness
from .identity import Identity, authenticate
from .online import generate_demo_trace
from .ontology.http import make_reader
from .ontology.http import router as ontology_router
from .governance.http import router as governance_router
# 迭代 6：演化证据与版本中心发布面同源同凭证；路由只在流开始时解析一次归属。
from .evolution_center.http import router as evolution_router
from .release_center.http import router as release_router
from .release_center.http import _ledger as _release_ledger
from .release_center.routing import route_release
# 迭代 7：反事实评测只有只读投影 + 受控受理，评测写面不在这个进程里（见 counterfactual/http.py）。
from .counterfactual.http import router as counterfactual_router
# 迭代 8：调度台在线面只有投影 + 受控受理，7 角色执行与扣费只在常驻 scheduler-worker 里（见 scheduler/http.py）。
from .scheduler.http import router as scheduler_router
from .runtime import DEMO_VERSION, Settings
from .store import RuntimeData, StoreUnavailable, build_store
from .telemetry import Observability

SSE_HEADERS = {
    "Cache-Control": "no-cache",
    "Connection": "keep-alive",
    "X-Accel-Buffering": "no",
}
EVAL_POLL_SECONDS = 1.0
EVAL_STREAM_HORIZON_SECONDS = 1800.0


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
    app.state.evaluation = AppEvaluationLedger(settings=settings)
    # 迭代 3：本体读取走独立只读身份；构造不连库，因此 D01/D02 的入口不受本体可用性影响。
    app.state.ontology = make_reader(settings)
    # 迭代 5：经验浏览同样只给读身份，写入口径只存在于离线命令里（构造同样不连库）。
    app.state.experience = make_experience_store(settings)
    try:
        yield
    finally:
        observability.shutdown()


app = FastAPI(title="Agent Ontology RSI Demo", lifespan=lifespan)
# 本体读取面与工作台同源同凭证：同一身份、同一服务端授权、同一版本锚点。
app.include_router(ontology_router)
# 迭代 4 治理面同样同源：/api/governance 复用服务端签发的 Demo Bearer。
app.include_router(governance_router)
# 迭代 5 经验浏览面：同源同凭证，只读，授权与脱敏都在服务端（见 experience_center/http.py）。
app.include_router(experience_router)
# 迭代 6 演化证据面（只读）与版本中心发布面（合法写路径），见各自 http 模块。
app.include_router(evolution_router)
app.include_router(release_router)
# 迭代 7 评测面：/api/counterfactual 只出公开投影与受理，四格执行只属于离线 runner 服务。
app.include_router(counterfactual_router)
# 迭代 8 调度面：/api/scheduler 只出首屏/队列/版本投影与受控受理、签批、回滚，
# 角色节点执行、扣费与放量只发生在常驻 Worker 的离线身份里。
app.include_router(scheduler_router)


def _store(request: Request) -> RuntimeData:
    return request.app.state.store


def _identity(request: Request) -> Identity:
    """Roles come from the verified token only: a self-reported role is never read."""
    identity = authenticate(request.app.state.settings, request.headers.get("Authorization"))
    if identity is None:
        raise HTTPException(status_code=401, detail="需要有效的 Demo Bearer 凭证")
    return identity


def _evaluation(request: Request) -> AppEvaluationLedger:
    return request.app.state.evaluation


@app.get("/api/evaluations/options", response_model=EvaluationOptions)
def evaluation_options(request: Request) -> EvaluationOptions:
    """What this identity may start and may read, with counts only: no stems, no oracle."""
    identity = _identity(request)
    ledger = _evaluation(request)
    roles = [identity.role]
    rows = ledger.options(roles)
    return EvaluationOptions(
        identity={"subject": identity.subject, "label": identity.label, "role": identity.role},
        can_start=any(identity.may(row["allowed_roles"]) for row in rows),
        options=[
            EvaluationOption(
                id=row["id"],
                label=row["label"],
                mode=row["mode"],
                question_count=int(row["question_count"]),
            )
            for row in rows
        ],
    )


@app.post("/api/evaluations/runs", response_model=EvaluationRun, status_code=202)
def evaluation_submit(request: Request, payload: EvaluationRunSubmit) -> EvaluationRun:
    identity = _identity(request)
    ledger = _evaluation(request)
    option = ledger.option(payload.option_id)
    if option is None:
        raise HTTPException(status_code=404, detail=f"unknown option {payload.option_id!r}")
    if not identity.may(option["allowed_roles"]):
        raise HTTPException(status_code=403, detail=f"角色 {identity.role} 无权发起 {option['id']}")
    try:
        submitted = ledger.submit(option, [identity.role], identity.subject)
    except EvalAnchorUnavailable as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    except RollingBatchUnavailable as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    return EvaluationRun.model_validate(submitted)


@app.get("/api/evaluations/runs", response_model=list[EvaluationRun])
def evaluation_runs(request: Request, limit: int = 20) -> list[EvaluationRun]:
    identity = _identity(request)
    rows = _evaluation(request).runs([identity.role], identity.subject, max(1, min(limit, 50)))
    return [EvaluationRun.model_validate(row) for row in rows]


@app.get("/api/evaluations/runs/{run_id}", response_model=EvaluationRun)
def evaluation_run(request: Request, run_id: str) -> EvaluationRun:
    """Read-back after a dropped stream: the same aggregate the SSE frames carry."""
    identity = _identity(request)
    row = _evaluation(request).run(run_id, [identity.role], identity.subject)
    if row is None:
        raise HTTPException(status_code=404, detail=f"run {run_id!r} 不存在或无权读取")
    return EvaluationRun.model_validate(row)


@app.get("/api/evaluations/runs/{run_id}/events")
async def evaluation_events(request: Request, run_id: str) -> StreamingResponse:
    """Progress frames, ending with one terminal frame; late subscribers re-read the run."""
    identity = _identity(request)
    ledger = _evaluation(request)
    roles = [identity.role]
    subject = identity.subject
    if ledger.run(run_id, roles, subject) is None:
        raise HTTPException(status_code=404, detail=f"run {run_id!r} 不存在或无权读取")

    async def frames() -> AsyncIterator[str]:
        last: tuple[str, int] | None = None
        deadline = time.monotonic() + EVAL_STREAM_HORIZON_SECONDS
        while True:
            row = ledger.run(run_id, roles, subject)
            if row is None:
                return
            report = EvaluationRun.model_validate(row)
            marker = (report.status, report.progress.completed)
            if marker != last:
                last = marker
                yield _sse(EvaluationFrame(name=EVAL_RUN_EVENT, data=report.model_dump()))
            if report.status in TERMINAL_EVALUATION_STATUSES:
                return
            if time.monotonic() >= deadline:
                return
            await asyncio.sleep(EVAL_POLL_SECONDS)

    return StreamingResponse(frames(), media_type="text/event-stream", headers=SSE_HEADERS)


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
    # 迭代 5：运行身份只来自服务端验签。不带令牌时是 Demo 操作员（服务端默认，不是调用方
    # 可声明的角色）；带令牌就必须验得过，伪造的令牌不会退化成默认作用域。
    identity = _run_identity(request)

    # 迭代 6：服务端灰度路由在流开始时解析一次——命中的 run 绑定候选发布包的资产树与
    # 版本锚点并随流传递（粘滞），此后放量/回退都不改变这次运行；灰度题在候选晋升为
    # 当前稳定发布后按生效全量换绑（登记锚点同源的题面不受影响）；账本不可达返回 None，
    # 即回到既有 D01 在线锚点路径，非灰度场景的入口与行为完全不变。
    release = route_release(_release_ledger(request), question.id, serving_bundle=question.bundle_id)

    async def frames() -> AsyncIterator[str]:
        try:
            async for frame in harness.stream(question.id, identity=identity, release=release):
                yield _sse(frame)
        except Exception as error:  # the stream already started: report, never raise
            yield _sse(RunFrame(name="run_error", data={"message": f"{type(error).__name__}: {error}"}))

    return StreamingResponse(frames(), media_type="text/event-stream", headers=SSE_HEADERS)


def _run_identity(request: Request) -> Identity | None:
    header = request.headers.get("Authorization")
    if not header:
        return None
    identity = authenticate(request.app.state.settings, header)
    if identity is None:
        raise HTTPException(status_code=401, detail="缺少有效 bearer token")
    return identity


@app.get("/api/traces/{trace_id}")
def trace(request: Request, trace_id: str) -> dict[str, Any]:
    """回放一条入库轨迹：本租户公开轨迹沿用旧入口，受限轨迹按服务端验签的归属边界放行。

    判定只看轨迹自带的来源列（写入时由服务端解析出的授权快照盖章）加版本化种子的边界规则，不看
    调用方是否知道 trace_id，也不看前端有没有把句柄藏起来：未知 id 与无权查看都是 `404`，无效凭据
    与对受限轨迹的匿名请求都是 `401`。别的租户跑出来的轨迹即使带着公开的默认章，也不属于本租户的
    公开经验，同样要先验签再判归属。
    """
    document = _store(request).trace(trace_id)
    if document is None:
        raise HTTPException(status_code=404, detail=f"trace {trace_id!r} not found")
    _authorize_trace(request, document)
    return document


def _authorize_trace(request: Request, document: dict[str, Any]) -> None:
    settings = request.app.state.settings
    visibility = honoured_trace_visibility(settings, document)
    tenant = str(document.get("tenant") or "")
    identity = _run_identity(request)
    if identity is None:
        # 匿名只沿用本租户公开轨迹的旧入口：来源是别的租户、或来源根本无从判断（迁移 0010 之前写入
        # 的迭代 5 轨迹）时，默认章再松也要先验签再判——无凭据的可读性是一种契约，不是缺章的副产品。
        if visibility == PUBLIC and tenant in ("", publishing_tenant(settings)):
            return
        raise HTTPException(status_code=401, detail="受限或来源未确认的轨迹需要有效的 Demo 凭据")
    try:
        grant = scope_for(settings, identity)
    except ScopeForbidden:
        raise HTTPException(status_code=404, detail=f"trace {document.get('trace_id')!r} not found") from None
    if not grant.reads_trace(document, settings):
        raise HTTPException(status_code=404, detail=f"trace {document.get('trace_id')!r} not found")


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


def _sse(frame: RunFrame | EvaluationFrame) -> str:
    body = json.dumps(frame.data, ensure_ascii=False, separators=(",", ":"))
    return f"event: {frame.name}\ndata: {body}\n\n"


@app.exception_handler(StoreUnavailable)
async def store_unavailable(_: Request, error: StoreUnavailable) -> JSONResponse:
    return JSONResponse(status_code=503, content={"detail": str(error)})
