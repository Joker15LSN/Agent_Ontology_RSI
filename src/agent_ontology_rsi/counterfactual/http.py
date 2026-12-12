"""``/api/counterfactual``：双层归因与配对反事实评测的只读投影面 + 受控触发入口。

界面沿用现有 Demo Bearer，服务端按租户与权限决定「能读哪份报告、能不能触发预置故障」：

* **POST 只受理，不执行**。请求体只有 ``case_id``（模型 ``extra="forbid"``，多带字段即 422），
  标准答案、Oracle 指令、阈值与门控结果在这里**没有字段可落**；真正的四格执行只发生在
  ``counterfactual-runner`` 一次性服务里（离线凭据 + 队列领取），在线进程不持有任何评测写面。
* **投影不泄漏**。响应体经 :func:`contracts.projection_for` 逐字段构造，题项级判分明细
  （``checks`` / ``authoritative`` / ``drift_values`` / 答复正文）在落账前就已被
  :func:`ledger.public_row` 抹掉，盲测标签只以聚合值出现；证据引用的 ``trace_id`` 再按
  调用方的轨迹归属逐条裁剪（:func:`_crop_evidence_handles`），给不出句柄就留 null 而不是假句柄。
* 缺结果不等于编造：未跑完/被阻断的运行返回空矩阵 + ``failures`` + 说明；
  交互项是否越界由服务端 ``gate`` 给出，页面不得从示意数据推断放行。
"""

from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Iterator, Sequence

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse

from ..experience_center.contracts import ScopeForbidden
from ..experience_center.grants import publishing_tenant, scope_for
from ..identity import AUTHORITATIVE_OWNER, RELEASE_MANAGER, Identity, authenticate
from .contracts import (
    CounterfactualFailure,
    CounterfactualRunRequest,
    CasesResponse,
    RunForbidden,
    RunSummary,
    RunsResponse,
    case_projection,
    projection_for,
)
from .engine import detail_for
from .ledger import make_counterfactual_ledger

IDEMPOTENCY_MIN = 4
# 触发预置故障评测的角色：掌握口径权威或发布权的一方才可写入评测运行（与版本中心
# 「放量只认 release_manager」同一取向）。读报告仍按租户放开。
TRIGGER_ROLES = (RELEASE_MANAGER, AUTHORITATIVE_OWNER)


@contextmanager
def failures() -> Iterator[None]:
    try:
        yield
    except CounterfactualFailure as error:
        raise HTTPException(status_code=error.status, detail=error.detail) from error


def _ledger(request: Request) -> Any:
    ledger = getattr(request.app.state, "counterfactual", None)
    if ledger is None:
        ledger = make_counterfactual_ledger(request.app.state.settings)
        request.app.state.counterfactual = ledger
    return ledger


def _identity(request: Request) -> Identity:
    identity = authenticate(request.app.state.settings, request.headers.get("Authorization"))
    if identity is None:
        raise HTTPException(status_code=401, detail="需要有效的 Demo Bearer 凭证")
    return identity


def _guard(request: Request, *, trigger: bool = False) -> Identity:
    """可读报告与可触发预置故障都收口到发布租户；异租户身份的 403 不区分存在与否。"""
    identity = _identity(request)
    if identity.tenant != publishing_tenant(request.app.state.settings):
        raise HTTPException(status_code=403, detail="当前身份所属租户不掌握评测账本")
    if trigger and not identity.may(TRIGGER_ROLES):
        raise HTTPException(status_code=403, detail="触发预置故障评测需要口径权威或发布权限")
    return identity


router = APIRouter(prefix="/api/counterfactual", tags=["counterfactual"])


@router.get("/cases")
def cases(request: Request) -> JSONResponse:
    identity = _guard(request)
    with failures():
        rows = _ledger(request).cases_public()
    # can_run 由服务端按角色算好下发：页面据此渲染按钮，不自行推断谁能触发故障。
    may_trigger = identity.may(TRIGGER_ROLES)
    return JSONResponse(
        content=CasesResponse(
            cases=[case_projection({**row, "can_run": bool(row.get("can_run", True)) and may_trigger}) for row in rows],
        ).model_dump(),
    )


@router.get("/runs")
def runs(request: Request) -> JSONResponse:
    identity = _guard(request)
    with failures():
        rows = _ledger(request).runs()
    visible = [row for row in rows if _readable(row, identity)]
    return JSONResponse(
        content=RunsResponse(
            runs=[
                RunSummary(
                    id=str(row["id"]),
                    case_id=str(row.get("case_id") or ""),
                    status=str(row.get("status") or "queued"),
                )
                for row in visible
            ],
        ).model_dump(),
    )


@router.post("/runs")
def create_run(request: Request, body: CounterfactualRunRequest) -> JSONResponse:
    identity = _guard(request, trigger=True)
    key = (request.headers.get("Idempotency-Key") or "").strip()
    if len(key) < IDEMPOTENCY_MIN:
        raise HTTPException(status_code=422, detail=f"触发预置故障评测必须携带 >= {IDEMPOTENCY_MIN} 字符的 Idempotency-Key")
    with failures():
        row, _created = _ledger(request).create_run(
            body.case_id,
            idempotency_key=key,
            subject=identity.subject,
            tenant=identity.tenant,
        )
    return JSONResponse(
        content=RunSummary(
            id=str(row["id"]),
            case_id=str(row.get("case_id") or ""),
            status=str(row.get("status") or "queued"),
        ).model_dump(),
    )


@router.get("/runs/{run_id}")
def run_detail(run_id: str, request: Request) -> JSONResponse:
    identity = _guard(request)
    with failures():
        row = _ledger(request).run(run_id)
        if row is None:
            raise HTTPException(status_code=404, detail=f"运行 {run_id} 不存在")
        if not _readable(row, identity):
            raise RunForbidden("当前身份无权读取该评测运行")
        return JSONResponse(content=_crop_evidence_handles(request, detail_for(row), identity))


def _crop_evidence_handles(request: Request, detail: dict[str, Any], identity: Identity) -> dict[str, Any]:
    """证据句柄只交给能回放它的身份：无权读到的 ``trace_id`` 置 null，记录本身不消失。

    判定用的是轨迹自己的那套规则——写入时盖的来源列 + :meth:`grants.Grant.reads_trace`，
    与 ``GET /api/traces/{trace_id}`` 同一口径。两处标准一旦不同，就会出现「报告给了句柄、
    回放却 404」的假可追溯，而可追溯性正是 §4.4 要求验收能顺着 trace 复看的地方。
    """
    rows: list[dict[str, Any]] = []
    for record in detail.get("interventions") or []:
        rows.extend(item for item in record.get("evidence") or [] if isinstance(item, dict))
    diagnosis = detail.get("diagnosis") or {}
    rows.extend(item for item in diagnosis.get("first_deviations") or [] if isinstance(item, dict))
    handles = sorted({str(item.get("trace_id")) for item in rows if item.get("trace_id")})
    if not handles:
        return detail
    settings = request.app.state.settings
    store = getattr(request.app.state, "store", None)
    origins = store.trace_origins(handles) if store is not None else {}
    try:
        grant = scope_for(settings, identity)
    except ScopeForbidden:
        # 连评测作用域都没有的身份，本就拿不到任何实况轨迹：句柄整批判空，报告仍可读。
        grant = None
    for item in rows:
        handle = str(item.get("trace_id") or "")
        origin = origins.get(handle)
        # 查无此行同样不给句柄：未入库/被契约隔离的轨迹，对谁都不该是可点开的引用。
        if grant is None or not handle or origin is None or not grant.reads_trace(origin, settings):
            item["trace_id"] = None
    return detail


def _readable(row: dict[str, Any], identity: Identity) -> bool:
    """运行行的可见性：无租户标记的历史行按发布租户可见，跨租户一律拒绝。"""
    owner = str(row.get("tenant") or "") or identity.tenant
    return owner == identity.tenant


__all__ = ["TRIGGER_ROLES", "failures", "router"]
