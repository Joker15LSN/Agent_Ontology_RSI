"""``/api/releases``：版本中心发布面——薄路由，规则一律来自 ``contracts``/``grants``。

路由只做五件事：验签 Bearer、核对租户边界、把角色交给授权模块、调用一次账本、把
:class:`ReleaseFailure` 翻译成状态码。状态码语义与治理面同一套习惯：
401 无效凭证；403 无效凭证以外的越权（租户不匹配或角色无此权）；404 不存在/不可见；
409 修订过期、非法状态转移、幂等键冲突或证据绑定不成立；422 请求体越界/缺 Idempotency-Key。

**租户判定先于账本读写**：发布账本与演化证据只归属发布租户，异租户身份在任何行被
读出之前就拿到 403，存在性本身不泄漏。POST 成功返回**更新后的发布结构**（附
``replayed`` 标记）；``allowed_actions`` 由服务端按 角色 × 状态 × 证据同源 逐行算出，
前端据此渲染，不自行推断门控结果。
"""

from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Iterator

from fastapi import APIRouter, Header, HTTPException, Request
from fastapi.responses import JSONResponse

from ..experience_center.grants import publishing_tenant
from ..identity import Identity, authenticate
from .contracts import (
    DecisionRequest,
    ReleaseFailure,
    RolloutRequest,
    detail_for,
    summary_for,
)
from .evidence import binding_view
from .grants import allowed_actions
from .ledger import make_ledger, replay_guard


@contextmanager
def failures() -> Iterator[None]:
    try:
        yield
    except ReleaseFailure as error:
        raise HTTPException(status_code=error.status, detail=error.detail) from error


def _identity(request: Request) -> Identity:
    identity = authenticate(request.app.state.settings, request.headers.get("Authorization"))
    if identity is None:
        raise HTTPException(status_code=401, detail="需要有效的 Demo Bearer 凭证")
    return identity


def _publisher_identity(request: Request) -> Identity:
    """租户边界：发布/证据账本只对发布租户的身份敞开，判定先于任何账本读取。"""
    identity = _identity(request)
    if identity.tenant != publishing_tenant(request.app.state.settings):
        raise HTTPException(status_code=403, detail="当前身份所属租户不掌握发布与演化账本")
    return identity


def _ledger(request: Request) -> Any:
    ledger = getattr(request.app.state, "releases", None)
    if ledger is None:
        ledger = make_ledger(request.app.state.settings)
        request.app.state.releases = ledger
    return ledger


def _actor(identity: Identity) -> dict[str, Any]:
    return {
        "subject": identity.subject,
        "role": identity.role,
        "label": getattr(identity, "label", ""),
        "tenant": identity.tenant,
    }


router = APIRouter(prefix="/api/releases", tags=["releases"])


@router.get("")
def releases(request: Request) -> JSONResponse:
    identity = _publisher_identity(request)
    with failures():
        ledger = _ledger(request)
        rows = ledger.rows()
        index = ledger.evidence_index()
    body = {
        "releases": [
            summary_for(row, allowed_actions(row, [identity.role], binding_view(row, index)))
            for row in rows
        ]
    }
    return JSONResponse(content=body)


@router.get("/{release_id}")
def release_detail(request: Request, release_id: str) -> JSONResponse:
    identity = _publisher_identity(request)
    with failures():
        ledger = _ledger(request)
        row = ledger.get(release_id)
        if row is None:
            raise HTTPException(status_code=404, detail="发布不存在或不可见")
        index = ledger.evidence_index()
        return JSONResponse(content=detail_for(
            row, allowed_actions(row, [identity.role], binding_view(row, index)), binding_view(row, index),
        ))


@router.post("/{release_id}/decision")
def release_decision(
    request: Request,
    release_id: str,
    payload: DecisionRequest,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> JSONResponse:
    """签批决策 approve|reject：L2 走治理审批人、L3 走授权业务负责人，否决含安全审查人。

    批准走账本写入事务内的证据同源判定；否决/回退永不被证据新鲜度阻挡。
    """
    if payload.decision not in ("approve", "reject"):
        raise HTTPException(status_code=422, detail="decision 只能是 approve 或 reject")
    identity = _publisher_identity(request)
    with failures():
        ledger = _ledger(request)
        key = replay_guard(idempotency_key)
        row, replayed = ledger.decide(
            release_id,
            payload,
            actor=_actor(identity),
            roles=[identity.role],
            idempotency_key=key,
        )
        index = ledger.evidence_index()
        body = {
            "release": detail_for(row, allowed_actions(row, [identity.role], binding_view(row, index)), binding_view(row, index)),
            "replayed": replayed,
        }
        return JSONResponse(content=body)


@router.post("/{release_id}/rollout")
def release_rollout(
    request: Request,
    release_id: str,
    payload: RolloutRequest,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> JSONResponse:
    """放量：只允许发布经理；权重与基线在一次事务里配平，非法起点/越界修订一律 409。

    绑定候选的发布上调权重前，同一事务内重算批准时点的那份证据绑定——证据被删、
    门控被翻负或基线已换代一律 409；降权回退不受影响。
    """
    identity = _publisher_identity(request)
    with failures():
        ledger = _ledger(request)
        key = replay_guard(idempotency_key)
        row, replayed = ledger.rollout(
            release_id,
            payload,
            actor=_actor(identity),
            roles=[identity.role],
            idempotency_key=key,
        )
        index = ledger.evidence_index()
        body = {
            "release": detail_for(row, allowed_actions(row, [identity.role], binding_view(row, index)), binding_view(row, index)),
            "replayed": replayed,
        }
        return JSONResponse(content=body)


__all__ = ["failures", "router"]
