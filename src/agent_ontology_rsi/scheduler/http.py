"""``/api/scheduler``：调度台在线面——八个接口全部是**投影 + 受控受理**，没有一条路径能把
阈值、预算、发布权重或模拟时钟写成调用方想要的样子。

状态码语义与治理面／版本中心／反事实面同一套习惯（401 无效凭证；403 越权、跨租户、
跨身份复用幂等键；404 未知或不可见；409 陈旧修订号、同主体同键换体、预算熔断挡住常规批次；
422 非法输入或缺 ``Idempotency-Key``），且**租户判定先于任何账本读取**：非发布租户身份在读到
第一行之前就拿到 403，存在性本身不泄漏。

三条边界决定了"页面看到的就是 Worker 跑出来的"：

* **同源**：``GET /overview`` 与 CLI ``scheduler-verify`` 调同一个
  :func:`.overview.overview_projection`；``GET /versions`` 与 Version Center 复用同一个发布账本
  适配器（``app.state.releases``），不存在第二套发布状态。
* **在线面不执行**：``POST /triggers`` 只做受控受理入队（判定读服务端账本，请求体自带的
  ``accuracy_drop_pp`` 只作事件载荷并与服务端实测值比对留痕）；角色节点执行、扣费、
  灰度阶梯 10%→100% 只发生在离线 Worker 身份里（见 :mod:`.supervisor`）。
* **签批与回滚是乐观锁写**：``POST /jobs/{id}/approve`` 只认所辖域的 Owner，同域二次签批 409；
  ``POST /rollback`` 的 ``rollback_duration_ms`` 是服务端同一次调用内实测的控制面耗时，
  同键重放复用首次测量——重放不会伪造第二次"回滚很快"。
"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime
from typing import Any, Iterator, Sequence

from fastapi import APIRouter, Header, HTTPException, Request
from fastapi.responses import JSONResponse

from ..experience_center.grants import publishing_tenant
from ..identity import Identity, authenticate
from ..release_center.contracts import ReleaseFailure
from . import contracts
from . import release as release_bridge
from . import supervisor
from . import trigger as clock
from .contracts import ApproveRequest, RollbackRequest, SchedulerInvalid, TriggerRequest
from .ledger import make_scheduler_ledger, now_iso, replay_guard
from .overview import overview_projection, viewer_permissions


@contextmanager
def failures() -> Iterator[None]:
    try:
        yield
    except contracts.SchedulerFailure as error:
        raise HTTPException(status_code=error.status, detail=error.detail) from error
    except ReleaseFailure as error:
        # 回滚/放量落在 Version Center 的账本上：它的越权与陈旧修订号在该翻成 403/409，
        # 不能被当成未知异常冒成 500。
        raise HTTPException(status_code=error.status, detail=error.detail) from error


def _identity(request: Request) -> Identity:
    identity = authenticate(request.app.state.settings, request.headers.get("Authorization"))
    if identity is None:
        raise HTTPException(status_code=401, detail="需要有效的 Demo Bearer 凭证")
    return identity


def _guard(request: Request) -> Identity:
    """调度账本与发布账本同属发布租户：异租户在任何账本读取之前 403。"""
    identity = _identity(request)
    if identity.tenant != publishing_tenant(request.app.state.settings):
        raise HTTPException(status_code=403, detail="当前身份所属租户不掌握调度与发布账本")
    return identity


def _actor(identity: Identity) -> dict[str, Any]:
    return {
        "subject": identity.subject,
        "role": identity.role,
        "label": getattr(identity, "label", ""),
        "tenant": identity.tenant,
    }


def _ledger(request: Request) -> Any:
    ledger = getattr(request.app.state, "scheduler", None)
    if ledger is None:
        ledger = make_scheduler_ledger(request.app.state.settings)
        request.app.state.scheduler = ledger
    return ledger


def _release_ledger(request: Request) -> Any:
    """与 Version Center 复用同一个发布账本适配器——两个面不可能给出两个发布状态。"""
    ledger = getattr(request.app.state, "releases", None)
    if ledger is None:
        ledger = release_bridge.make_release_ledger(request.app.state.settings)
        request.app.state.releases = ledger
    return ledger


def _moment(request: Request) -> datetime:
    """服务端时钟：环境配置 → 离线 CLI 落库 → 墙钟；请求侧没有任何字段能自带时刻。"""
    moment, _source = clock.current_moment(request.app.state.settings, _ledger(request))
    return moment


def _split(raw: str | None, *, field: str, allowed: Sequence[str]) -> list[str]:
    text = str(raw or "").strip()
    if not text:
        return []
    values = [item.strip() for item in text.split(",") if item.strip()]
    unknown = [item for item in values if item not in allowed]
    if unknown:
        raise SchedulerInvalid(f"{field} 取值非法: {'、'.join(unknown)}（可用: {'、'.join(allowed)}）")
    return values


def _bounded_limit(raw: int | None) -> int:
    value = int(raw or 20)
    if value < 1 or value > 200:
        raise SchedulerInvalid("limit 需要在 1..200 之间")
    return value


router = APIRouter(prefix="/api/scheduler", tags=["scheduler"])


@router.get("/overview")
def overview(request: Request) -> JSONResponse:
    """首屏投影：时钟来源、触发判定、预算熔断、队列、角色契约、题库/AGE 证据、跨域演示脚本。"""
    identity = _guard(request)
    with failures():
        body = overview_projection(
            request.app.state.settings,
            _ledger(request),
            roles=[identity.role],
            release_ledger=_release_ledger(request),
        )
    return JSONResponse(content=body)


@router.get("/jobs")
def jobs(request: Request, status: str | None = None, kind: str | None = None, limit: int | None = None) -> JSONResponse:
    """队列视图：与 Worker 领取读同一张 scheduler.job 表，这里只读、不入队、不推进。"""
    identity = _guard(request)
    with failures():
        wanted = _split(status, field="status", allowed=contracts.JOB_STATES)
        kinds = _split(kind, field="kind", allowed=contracts.TRIGGER_KINDS)
        rows = _ledger(request).jobs(status=wanted or None, limit=_bounded_limit(limit))
        if kinds:
            rows = [row for row in rows if str(row.get("kind") or "") in kinds]
        body = {
            "jobs": rows,
            "filters": {"status": wanted, "kind": kinds, "limit": _bounded_limit(limit)},
            "states": list(contracts.JOB_STATES),
            "detail_hint": "节点轨迹与签批门需读 GET /api/scheduler/jobs/{job_id}",
            "viewer": viewer_permissions([identity.role]),
        }
    return JSONResponse(content=body)


@router.post("/triggers")
def trigger(
    request: Request,
    body: TriggerRequest,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> JSONResponse:
    """受控受理入口：只登记事件并把任务投进队列，执行与扣费发生在离线 Worker 身份里。"""
    identity = _guard(request)
    with failures():
        row, replayed = _ledger(request).accept_trigger(
            body,
            actor=_actor(identity),
            roles=[identity.role],
            idempotency_key=replay_guard(idempotency_key),
            moment=_moment(request),
        )
        payload = {
            "job": contracts.job_summary(row),
            "decision": dict(row.get("trigger_decision") or {}),
            "replayed": bool(replayed),
            "next": "等待 scheduler-worker 领取（POST 不执行角色节点，也不扣费）",
        }
    return JSONResponse(content=payload)


@router.get("/jobs/{job_id}")
def job_detail(job_id: str, request: Request) -> JSONResponse:
    """任务详情：七角色节点轨迹 + 双 Owner 签批门 + 灰度观察态 + 失败留痕。"""
    _guard(request)
    with failures():
        ledger = _ledger(request)
        detail = ledger.job(job_id, observed_at=now_iso(_moment(request)))
        if detail is None:
            raise HTTPException(status_code=404, detail=f"调度任务 {job_id} 不存在或不可见")
        detail["supervisor"] = {
            "roles": supervisor.role_status_projection(ledger, job_id),
            "deterministic_roles": list(contracts.DETERMINISTIC_ROLES),
            "note": "每步都有独立 Idempotency-Key：重启后 done 节点复用产物，只有 failed 节点才重试",
        }
        detail["audits"] = ledger.audits(job_id, limit=20)
    return JSONResponse(content=detail)


@router.post("/jobs/{job_id}/approve")
def approve(
    job_id: str,
    request: Request,
    body: ApproveRequest,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> JSONResponse:
    """双 Owner 分域签批（经营360 + 员工360 各一签）：只抬任务状态，不碰发布权重。"""
    identity = _guard(request)
    with failures():
        ledger = _ledger(request)
        moment = _moment(request)
        row, replayed = ledger.approve(
            job_id,
            body,
            actor=_actor(identity),
            roles=[identity.role],
            idempotency_key=replay_guard(idempotency_key),
            moment=moment,
        )
        # 响应里的 job 与 GET /jobs/{job_id} 同一份投影（含灰度观察态对服务端时钟的派生）。
        detail = ledger.job(job_id, observed_at=now_iso(moment)) or contracts.job_detail(
            row, role_inputs=ledger.role_inputs(), observed_at=now_iso(moment)
        )
        gate = dict(detail.get("approval_gate") or contracts.approval_gate(detail, detail.get("approvals") or []))
        payload = {
            "job": detail,
            "approval_gate": gate,
            "replayed": bool(replayed),
            "next": (
                f"双 Owner 齐签 → Worker 下一次巡检落地 {contracts.CANARY_WEIGHT_PERCENT}% 灰度并开始模拟 "
                f"{contracts.CANARY_OBSERVE_HOURS} 小时观察"
                if str(detail.get("status")) == "canary_observing"
                else "签批已留痕，仍待其余 Owner 或后续巡检"
            ),
        }
    return JSONResponse(content=payload)


@router.get("/versions")
def versions(request: Request) -> JSONResponse:
    """版本视图：基线/候选绑定 + 权重历史 + 服务端 can_rollback + 探针题的路由归属。"""
    identity = _guard(request)
    with failures():
        body = release_bridge.versions_projection(
            request.app.state.settings,
            _ledger(request),
            roles=[identity.role],
            release_ledger=_release_ledger(request),
        )
    return JSONResponse(content=body)


def _rollback_response(request: Request, body: RollbackRequest, identity: Identity, idempotency_key: str | None) -> JSONResponse:
    """两条回滚路径共用的执行体：同一动作、同一份实测耗时与审计，只是发布号来自体还是路径。"""
    with failures():
        scheduler_ledger = _ledger(request)
        moment = _moment(request)
        payload = release_bridge.run_rollback(
            request.app.state.settings,
            scheduler_ledger,
            body,
            actor=_actor(identity),
            roles=[identity.role],
            idempotency_key=replay_guard(idempotency_key),
            moment=moment,
            release_ledger=_release_ledger(request),
        )
        job_id = str(payload.get("job_id") or body.job_id or "")
        body_out = {
            **payload,
            "rollback": payload,
            "replayed": bool(payload.get("replayed")),
            "job": scheduler_ledger.job(job_id, observed_at=now_iso(moment)) if job_id else None,
            "next": "在线路由已回到旧稳定发布包；在飞会话仍绑流开始时的快照",
        }
    return JSONResponse(content=body_out)


@router.post("/rollback")
def rollback(
    request: Request,
    body: RollbackRequest,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> JSONResponse:
    """授权一键回滚（发布号在请求体里）：同一动作同时写发布审计与调度审计，耗时是服务端实测而非 SLA 抄写。"""
    return _rollback_response(request, body, _guard(request), idempotency_key)


@router.post("/versions/{release_id}/rollback")
def rollback_version(
    release_id: str,
    request: Request,
    body: RollbackRequest,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> JSONResponse:
    """共享契约路径：把要撤下的发布包写在路径上，请求体只带落点、理由与期望修订号。

    路径与请求体同时给了 ``release_id`` 时以路径为准——版本中心里点的是哪一行，回滚的就是哪一行。
    """
    identity = _guard(request)
    wanted = str(release_id or "").strip()
    if not wanted:
        raise HTTPException(status_code=404, detail="需要提供要撤下的发布包")
    return _rollback_response(request, body.model_copy(update={"release_id": wanted}), identity, idempotency_key)


__all__ = ["failures", "router"]
