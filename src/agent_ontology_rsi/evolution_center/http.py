"""``/api/evolution``：优化中心只读投影面——浏览器永远只能 GET。

候选、配对报告与门控运行全部由受控离线入口（``cli.py`` 的 evolution-* 命令与
``bootstrap.py``）写入；本路由用 ``demo_release`` 只读身份读账本，投影走
``contracts.projection_for``——模型 ``extra="forbid"``，盲测题干/标签/答案在这些结构
里**没有字段可落**，泄漏面在契约层就是空集，而不是靠运行时过滤。

未运行或未授权的指标保持 null 并带 ``status``，前端按 ``gates[].status`` 呈现，
不自行推断门控结果。
"""

from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Iterator

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse

from ..identity import authenticate
from .contracts import CandidateSummary, EvolutionFailure, CandidateUnavailable, projection_for
from .ledger import make_ledger


@contextmanager
def failures() -> Iterator[None]:
    try:
        yield
    except EvolutionFailure as error:
        raise HTTPException(status_code=error.status, detail=error.detail) from error


def _ledger(request: Request) -> Any:
    ledger = getattr(request.app.state, "evolution", None)
    if ledger is None:
        ledger = make_ledger(request.app.state.settings)
        request.app.state.evolution = ledger
    return ledger


router = APIRouter(prefix="/api/evolution", tags=["evolution"])


def _guard(request: Request) -> None:
    if authenticate(request.app.state.settings, request.headers.get("Authorization")) is None:
        raise HTTPException(status_code=401, detail="需要有效的 Demo Bearer 凭证")


@router.get("/candidates")
def candidates(request: Request) -> JSONResponse:
    _guard(request)
    with failures():
        rows = _ledger(request).candidates()
    body = {
        "candidates": [
            CandidateSummary(
                id=str(row["id"]),
                title=str(row.get("title") or ""),
                domains=list(row.get("domains") or []),
                status=str(row.get("status") or "proposed"),
            ).model_dump()
            for row in rows
        ]
    }
    return JSONResponse(content=body)


@router.get("/candidates/{candidate_id}")
def candidate_detail(request: Request, candidate_id: str) -> JSONResponse:
    _guard(request)
    with failures():
        row = _ledger(request).candidate(candidate_id)
        if row is None:
            raise CandidateUnavailable(f"候选 {candidate_id} 不存在")
        return JSONResponse(content=projection_for(row).model_dump())


__all__ = ["failures", "router"]
