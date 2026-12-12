"""版本中心单一契约模块：发布状态机、请求/响应结构与失败→状态码映射。

浏览器侧看到的 ``allowed_actions`` 由服务端角色+状态算出（``grants.py``），前端不自行
推断门控结果。POST 面只接受 ``DecisionRequest`` / ``RolloutRequest`` / ``RollbackRequest``
三个收紧的结构——``extra="forbid"`` 让"偷偷带上身份/租户字段"在 422 处就失败，而不是被忽略。
"""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from pydantic import BaseModel, ConfigDict, Field, JsonValue, StrictInt


RELEASE_STATES = (
    "draft",         # GitOps 定义已登记，尚未跑门控
    "gated",         # 双层确定性门控通过，等待签批
    "gate_failed",   # 门控否决（可回炉重跑）
    "approved",      # 治理角色签批通过，等待放量
    "rejected",      # 签批否决（终态，证据保留）
    "canary",        # 服务端灰度中，权重 0<w<100
    "stable",        # 全量在线运行时
    "rolled_back",   # 灰度回退（可退役，不可再放量）
    "retired",       # 退役（终态）
)
RELEASE_TERMINAL = ("rejected", "retired")

RELEASE_TRANSITIONS: dict[str, tuple[str, ...]] = {
    "draft": ("gated", "gate_failed"),
    "gated": ("approved", "rejected"),
    "gate_failed": ("draft", "rejected"),
    "approved": ("canary", "stable", "rejected"),
    "canary": ("stable", "rolled_back"),
    "rolled_back": ("retired",),
    "stable": ("retired",),
    "rejected": (),
    "retired": (),
}

DECISIONS = ("approve", "reject")
# 签批动作 → 目标状态；reject 在灰度中即回退（决策权覆盖放量态）。
DECISION_TARGETS: dict[str, dict[str, str]] = {
    "approve": {"gated": "approved"},
    "reject": {"gated": "rejected", "approved": "rejected", "canary": "rolled_back"},
}


def may_release_transition(current: str, to: str) -> bool:
    return to in RELEASE_TRANSITIONS.get(current, ())


def decision_target(status: str, decision: str) -> str | None:
    return DECISION_TARGETS.get(decision, {}).get(status)


def rollout_target(status: str, weight_percent: int) -> str | None:
    """放量后的状态：0=回退，100=全量，其余=灰度；非法起点返回 None。"""
    if status not in ("approved", "canary"):
        return None
    if weight_percent == 0:
        return "rolled_back" if status == "canary" else None
    if weight_percent == 100:
        return "stable"
    return "canary"


class DecisionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    decision: str
    expected_revision: StrictInt
    reason: str = Field(min_length=1)


class RolloutRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    weight_percent: StrictInt = Field(ge=0, le=100)
    expected_revision: StrictInt
    reason: str = Field(min_length=1)


# 迭代 8 §6.1：授权一键回滚。回滚把**已退役/已回退**的旧稳定包重新置为服务态，这是
# RELEASE_TRANSITIONS 之外的受控特权转移（只有发布经理/口径权威在 grants 里被允许），
# 因此单列一组起点状态，不复用普通放量/决策的出边。
ROLLBACK_SOURCES = ("canary", "stable")
ROLLBACK_DESTINATION_STATES = ("stable", "retired", "rolled_back")


class RollbackRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    target_release_id: str = Field(min_length=1)
    expected_revision: StrictInt
    reason: str = Field(min_length=1)


def rollback_destination(rows: Sequence[Mapping[str, Any]], target: Mapping[str, Any]) -> Mapping[str, Any] | None:
    """回滚目标只在服务端挑选：优先该发布登记的基线，其次最近一个可恢复的旧稳定/退役包。

    请求体只能给出 ``target_release_id`` 表达意图，服务端仍然以账本里的状态与登记基线为准——
    不可恢复的行（rejected、或就是自己）一律返回 None，由写侧转成 409。
    """
    wanted = str(target.get("target_release_id") or "") or str(target.get("baseline_release_id") or "")
    rows = [row for row in rows if str(row.get("id")) != str(target.get("id"))]
    if wanted:
        hit = next((row for row in rows if str(row.get("id")) == wanted), None)
        if hit is None:
            return None
        return hit if str(hit.get("status") or "") in ROLLBACK_DESTINATION_STATES else None
    for status in ("stable", "rolled_back", "retired"):
        hit = next((row for row in rows if str(row.get("status") or "") == status), None)
        if hit is not None:
            return hit
    return None


class ReleaseSummary(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str
    status: str
    revision: int
    weight_percent: int
    allowed_actions: list[str] = Field(default_factory=list)


class ReleaseDetail(ReleaseSummary):
    model_config = ConfigDict(extra="forbid")

    compatibility: dict[str, JsonValue] = Field(default_factory=dict)
    approvals: list[dict[str, JsonValue]] = Field(default_factory=list)
    audit: list[dict[str, JsonValue]] = Field(default_factory=list)
    anchors: dict[str, JsonValue] = Field(default_factory=dict)
    # 增量字段：候选绑定发布的证据同源判定（unbound 行为空 dict），前端据此解释
    # ``allowed_actions`` 为什么少一项；既有字段名与状态码全部保持不变。
    evidence: dict[str, JsonValue] = Field(default_factory=dict)


class ReleaseFailure(Exception):
    status = 500

    def __init__(self, detail: str) -> None:
        super().__init__(detail)
        self.detail = detail


class ReleaseForbidden(ReleaseFailure):
    status = 403


class ReleaseInvisible(ReleaseFailure):
    status = 404


class ReleaseConflict(ReleaseFailure):
    status = 409


class ReleaseInvalid(ReleaseFailure):
    status = 422


def summary_for(row: dict[str, Any], actions: list[str]) -> dict[str, Any]:
    return ReleaseSummary(
        id=str(row["id"]),
        status=str(row["status"]),
        revision=int(row.get("revision") or 0),
        weight_percent=int(row.get("weight_percent") or 0),
        allowed_actions=list(actions),
    ).model_dump()


def detail_for(row: dict[str, Any], actions: list[str], evidence: dict[str, Any] | None = None) -> dict[str, Any]:
    return ReleaseDetail(
        **summary_for(row, actions),
        compatibility=dict(row.get("compatibility") or {}),
        approvals=[dict(item) for item in row.get("approvals") or []],
        audit=[dict(item) for item in row.get("audit") or []],
        anchors=dict(row.get("anchors") or {}),
        evidence=dict(evidence or {}),
    ).model_dump()


__all__ = [
    "DECISIONS",
    "DECISION_TARGETS",
    "DecisionRequest",
    "RELEASE_STATES",
    "RELEASE_TERMINAL",
    "RELEASE_TRANSITIONS",
    "ROLLBACK_DESTINATION_STATES",
    "ROLLBACK_SOURCES",
    "ReleaseConflict",
    "ReleaseDetail",
    "ReleaseFailure",
    "ReleaseForbidden",
    "ReleaseInvalid",
    "ReleaseInvisible",
    "ReleaseSummary",
    "RollbackRequest",
    "RolloutRequest",
    "decision_target",
    "detail_for",
    "may_release_transition",
    "rollback_destination",
    "rollout_target",
    "summary_for",
]
