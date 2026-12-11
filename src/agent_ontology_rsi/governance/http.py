"""``/api/governance``：共同 HTTP 契约的治理面——同样刻意地薄。

每条路由只做四件事：验签 Bearer、把权限收敛为 :class:`GovernanceGrant`、调用一次
账本接口、把 :class:`GovernanceFailure` 翻译成状态码。状态机与授权规则一概不在这里
出现第二次（全部来自 :mod:`.contracts`），因此工作台、CLI 与 Codex 验收看到的是
同一个实现。

状态码语义（文档见 docs/architecture.md 治理面一节）：
- 401 无效凭证；403 已知资源但角色无决策权；404 跨租户/域外/不存在的工单
  （读授权失败一律"不可见"）；409 revision 或幂等键冲突（客户端应刷新详情）；
- 422 契约输入无效（缺 Idempotency-Key、请求体越界字段、非法 DSL）。
"""

from __future__ import annotations

from contextlib import contextmanager
from typing import Iterator

from fastapi import APIRouter, Header, HTTPException, Request
from fastapi.responses import JSONResponse

from ..identity import Identity, authenticate
from ..runtime import Settings
from .contracts import (
    CandidateView,
    DecisionForbidden,
    DecisionRequest,
    GovernanceFailure,
    GovernanceGrant,
    IssueDetail,
    IssueQueue,
    IssueRecord,
    IssueSummary,
    IssueUnavailable,
    RevisionConflict,
    allowed_actions,
    iso,
    may_read,
)
from .grants import grant_for_identity
from .ledger import PostgresGovernanceLedger


@contextmanager
def failures() -> Iterator[None]:
    try:
        yield
    except GovernanceFailure as error:
        raise HTTPException(status_code=error.status, detail=error.detail) from error


def ledger_for(request: Request) -> PostgresGovernanceLedger:
    ledger = getattr(request.app.state, "governance", None)
    if ledger is None:
        settings: Settings = request.app.state.settings
        if not settings.governance_database_url:
            raise HTTPException(status_code=503, detail="治理账本未配置（缺少 ONTOLOGY_GOVERNANCE_DATABASE_URL）")
        from ..runtime import clock_now

        ledger = PostgresGovernanceLedger(settings.governance_database_url, clock=lambda: clock_now(settings))
        request.app.state.governance = ledger
    return ledger


def governance_identity(request: Request) -> tuple[Identity, GovernanceGrant]:
    settings: Settings = request.app.state.settings
    identity = authenticate(settings, request.headers.get("Authorization"))
    if identity is None:
        raise HTTPException(status_code=401, detail="需要有效的 Demo Bearer 凭证")
    with failures():
        grant = grant_for_identity(identity)
        if grant is None:
            raise DecisionForbidden(f"角色 {identity.role} 在治理面没有入口")
    return identity, grant


router = APIRouter(prefix="/api/governance", tags=["governance"])


def _summary(record: IssueRecord) -> IssueSummary:
    return IssueSummary(
        id=record.id,
        title=record.title,
        domain=record.domain,
        source=record.source,
        state=record.state,
        governance_tier=record.tier,
        updated_at=iso(record.updated_at),
        revision=record.revision,
    )


def _detail(record: IssueRecord, grant: GovernanceGrant) -> IssueDetail:
    candidate = None
    if record.candidate_ver or record.patch:
        evidence_view = list(record.evidence)
        if not evidence_view:
            evidence_view = [
                {"id": op["evidence_id"], "title": op.get("title", ""), "description": op.get("description", "")}
                for op in record.patch
                if op.get("op") == "ATTACH_EVIDENCE"
            ]
        candidate = CandidateView(
            id=record.candidate_ver or f"cand:{record.id}",
            base_version=record.base_version,
            version=record.candidate_ver,
            patch=record.patch,
            evidence=evidence_view,
            impact=record.impact,
            evaluation=record.evaluation,
            expected_improvements=record.expected_improvements,
            approval=record.approval,
        )
    return IssueDetail(
        **_summary(record).model_dump(),
        reason=record.reason,
        transitions=record.transitions,
        allowed_actions=allowed_actions(grant, record),  # type: ignore[arg-type]
        candidate=candidate,
    )


@router.get("/issues")
def issues(request: Request) -> JSONResponse:
    """工单队列：只返回读授权范围内的摘要，按更新时间倒序。"""
    identity, grant = governance_identity(request)
    with failures():
        records = ledger_for(request).queue()
    visible = [record for record in records if may_read(grant, record)]
    queue = IssueQueue(issues=[_summary(record) for record in visible])
    return JSONResponse(content=queue.model_dump(mode="json"))


@router.get("/issues/{issue_id}")
def issue_detail(request: Request, issue_id: str) -> JSONResponse:
    """工单详情：候选（含 Patch Diff、证据、影响面、四层评估、审批）与审计轨迹。"""
    identity, grant = governance_identity(request)
    with failures():
        record = ledger_for(request).fetch(issue_id)
        if record is None or not may_read(grant, record):
            # 读不到的详情引用与不存在的工单同一个答案，不泄露存在性。
            raise IssueUnavailable("工单不存在或不在当前授权范围内")
        return JSONResponse(content=_detail(record, grant).model_dump(mode="json"))


@router.post("/issues/{issue_id}/decision")
def issue_decision(
    request: Request,
    issue_id: str,
    payload: DecisionRequest,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> JSONResponse:
    """审批决策：仅 PENDING_APPROVAL 可决策；带乐观锁与幂等重放。"""
    if not idempotency_key or not idempotency_key.strip():
        raise HTTPException(
            status_code=422,
            detail="缺少 Idempotency-Key 请求头：同一决策必须可安全重放",
        )
    identity, grant = governance_identity(request)
    with failures():
        ledger = ledger_for(request)
        record = ledger.fetch(issue_id)
        if record is None or not may_read(grant, record):
            raise IssueUnavailable("工单不存在或不在当前授权范围内")
        if record.state != "PENDING_APPROVAL":
            # 已落账的决策必须仍可安全重放：先让账本按 (issue, key, 请求体) 精确重放；
            # 键同体异或纯越权状态推进才按乐观锁冲突处理。
            try:
                replayed = ledger.decide(
                    grant=grant,
                    subject=identity.subject,
                    role=identity.role,
                    issue_id=issue_id,
                    decision=payload.decision,
                    reason=payload.reason,
                    expected_revision=payload.expected_revision,
                    idempotency_key=idempotency_key.strip(),
                )
            except DecisionForbidden as forbidden:
                raise RevisionConflict(
                    f"当前状态 {record.state} 不接受审批决策（仅 PENDING_APPROVAL 可）"
                ) from forbidden
            return JSONResponse(content=_detail(replayed, grant).model_dump(mode="json"))
        updated = ledger.decide(
            grant=grant,
            subject=identity.subject,
            role=identity.role,
            issue_id=issue_id,
            decision=payload.decision,
            reason=payload.reason,
            expected_revision=payload.expected_revision,
            idempotency_key=idempotency_key.strip(),
        )
        return JSONResponse(content=_detail(updated, grant).model_dump(mode="json"))


__all__ = ["failures", "governance_identity", "ledger_for", "router"]
