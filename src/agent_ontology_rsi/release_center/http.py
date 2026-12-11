"""``/api/releases``：版本中心发布面——薄路由，规则一律来自 ``contracts``/``grants``。

路由只做四件事：验签 Bearer、把角色交给授权模块、调用一次账本、把
:class:`ReleaseFailure` 翻译成状态码。状态码语义与治理面同一套习惯：
401 无效凭证；403 已知发布但角色无此权；404 不存在/不可见；
409 修订过期、非法状态转移或幂等键冲突；422 请求体越界/缺 Idempotency-Key。

POST 成功返回**更新后的发布结构**（附 ``replayed`` 标记）；``allowed_actions``
由服务端逐行算出，前端据此渲染，不自行推断门控结果。
"""

from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Iterator

from fastapi import APIRouter, Header, HTTPException, Request
from fastapi.responses import JSONResponse

from ..identity import Identity, authenticate
from .contracts import (
    DecisionRequest,
    ReleaseFailure,
    RolloutRequest,
    detail_for,
    summary_for,
)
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


def _ledger(request: Request) -> Any:
    ledger = getattr(request.app.state, "releases", None)
    if ledger is None:
        ledger = make_ledger(request.app.state.settings)
        request.app.state.releases = ledger
    return ledger


def _actor(identity: Identity) -> dict[str, Any]:
    return {"subject": identity.subject, "role": identity.role, "label": getattr(identity, "label", "")}


router = APIRouter(prefix="/api/releases", tags=["releases"])


@router.get("")
def releases(request: Request) -> JSONResponse:
    identity = _identity(request)
    with failures():
        rows = _ledger(request).rows()
    body = {"releases": [summary_for(row, allowed_actions(row, [identity.role])) for row in rows]}
    return JSONResponse(content=body)


@router.get("/{release_id}")
def release_detail(request: Request, release_id: str) -> JSONResponse:
    identity = _identity(request)
    with failures():
        row = _ledger(request).get(release_id)
        if row is None:
            raise HTTPException(status_code=404, detail="发布不存在或不可见")
        return JSONResponse(content=detail_for(row, allowed_actions(row, [identity.role])))


@router.post("/{release_id}/decision")
def release_decision(
    request: Request,
    release_id: str,
    payload: DecisionRequest,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> JSONResponse:
    """签批决策 approve|reject：L2 走治理审批人、L3 走授权业务负责人，否决含安全审查人。"""
    if payload.decision not in ("approve", "reject"):
        raise HTTPException(status_code=422, detail="decision 只能是 approve 或 reject")
    identity = _identity(request)
    with failures():
        key = replay_guard(idempotency_key)
        row, replayed = _ledger(request).decide(
            release_id,
            payload,
            actor=_actor(identity),
            roles=[identity.role],
            idempotency_key=key,
        )
        body = {"release": detail_for(row, allowed_actions(row, [identity.role])), "replayed": replayed}
        return JSONResponse(content=body)


@router.post("/{release_id}/rollout")
def release_rollout(
    request: Request,
    release_id: str,
    payload: RolloutRequest,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> JSONResponse:
    """放量：只允许发布经理；权重与基线在一次事务里配平，非法起点/越界修订一律 409。"""
    identity = _identity(request)
    with failures():
        key = replay_guard(idempotency_key)
        row, replayed = _ledger(request).rollout(
            release_id,
            payload,
            actor=_actor(identity),
            roles=[identity.role],
            idempotency_key=key,
        )
        body = {"release": detail_for(row, allowed_actions(row, [identity.role])), "replayed": replayed}
        return JSONResponse(content=body)


__all__ = ["failures", "router"]
