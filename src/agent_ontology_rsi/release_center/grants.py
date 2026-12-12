"""发布动作授权：角色 × 状态 → ``allowed_actions``，与判定共用同一份规则。

L2/L3 风险按迭代计划由**既有治理角色**审批：L1/L2 走 ``governance_approver``，
L3 必须 ``authoritative_owner`` 签批；``security_reviewer`` 只有否决权（含灰度中回退），
没有放行权；放量只认 ``release_manager``。``allowed_actions`` 在服务端逐行计算并随
响应下发——前端据此渲染按钮，从不自行推断门控或权限结果。
"""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from ..identity import AUTHORITATIVE_OWNER, GOVERNANCE_APPROVER, RELEASE_MANAGER, SECURITY_REVIEWER
from .contracts import ROLLBACK_SOURCES, ReleaseConflict, ReleaseForbidden, decision_target, rollout_target

APPROVE_ROLES_BY_RISK = {"L1": (GOVERNANCE_APPROVER,), "L2": (GOVERNANCE_APPROVER,), "L3": (AUTHORITATIVE_OWNER,)}
REJECT_ROLES = (GOVERNANCE_APPROVER, AUTHORITATIVE_OWNER, SECURITY_REVIEWER)
ROLLOUT_ROLES = (RELEASE_MANAGER,)
# 迭代 8 §6.1：授权一键回滚只认发布经理与口径权威——回滚会把已退役的旧稳定包重新置为服务态，
# 属于状态机之外的受控特权转移，因此不跟随放量/否决的角色清单，单独锁一档。
ROLLBACK_ROLES = (RELEASE_MANAGER, AUTHORITATIVE_OWNER)


def _holds(roles: Sequence[str], wanted: Sequence[str]) -> bool:
    return any(role in roles for role in wanted)


def may_approve(row: dict[str, Any], roles: Sequence[str]) -> bool:
    if str(row.get("status") or "") != "gated":
        return False
    risk = str(row.get("risk_tier") or "L2")
    return _holds(roles, APPROVE_ROLES_BY_RISK.get(risk, (GOVERNANCE_APPROVER,)))


def may_reject(row: dict[str, Any], roles: Sequence[str]) -> bool:
    return decision_target(str(row.get("status") or ""), "reject") is not None and _holds(roles, REJECT_ROLES)


def may_rollout(row: dict[str, Any], roles: Sequence[str]) -> bool:
    return rollout_target(str(row.get("status") or ""), 1) is not None and _holds(roles, ROLLOUT_ROLES)


def allowed_actions(
    row: dict[str, Any],
    roles: Sequence[str],
    evidence: Mapping[str, Any] | None = None,
) -> list[str]:
    """角色 × 状态 → 动作清单；绑定发布再叠一层证据同源判定。

    ``evidence.status == "blocked"`` 时去掉 approve——前端按钮与账本裁决一致；
    reject/rollout 保留：降权与回退是止血路径，服务端会在写入事务里按目标权重
    决定是否还需要证据（上调 409、回退放行）。
    """
    actions: list[str] = []
    blocked = str((evidence or {}).get("status") or "") == "blocked"
    if may_approve(row, roles) and not blocked:
        actions.append("approve")
    if may_reject(row, roles):
        actions.append("reject")
    if may_rollout(row, roles) and not row.get("scheduler_managed"):
        actions.append("rollout")
    return actions


def authorize_decision(row: dict[str, Any], roles: Sequence[str], decision: str) -> None:
    """判定"能不能做"只在服务端做一次：越权即 403，非法起点即 409。"""
    status = str(row.get("status") or "")
    if decision_target(status, decision) is None:
        raise ReleaseConflict(f"状态 {status} 不接受 {decision} 决策")
    if decision == "approve":
        if not _holds(roles, APPROVE_ROLES_BY_RISK.get(str(row.get("risk_tier") or "L2"), (GOVERNANCE_APPROVER,))):
            risk = str(row.get("risk_tier") or "L2")
            raise ReleaseForbidden(f"{risk} 风险发布的签批角色不匹配")
    elif not _holds(roles, REJECT_ROLES):
        raise ReleaseForbidden("当前身份没有发布否决权")


def authorize_rollout(row: dict[str, Any], roles: Sequence[str]) -> None:
    if not _holds(roles, ROLLOUT_ROLES):
        raise ReleaseForbidden("放量只允许发布经理角色")


def may_rollback(row: dict[str, Any], roles: Sequence[str]) -> bool:
    """读侧谓词：与 :func:`authorize_rollback` 同一角色口径，供版本视图判定按钮可达性。"""
    return str(row.get("status") or "") in ROLLBACK_SOURCES and _holds(roles, ROLLBACK_ROLES)


def authorize_rollback(row: dict[str, Any], roles: Sequence[str]) -> None:
    """回滚的角色闸门：只有授权身份能触发一键回滚，起点状态合法性由写侧判定（409）。"""
    if not _holds(roles, ROLLBACK_ROLES):
        raise ReleaseForbidden("一键回滚需要发布经理或口径权威身份")


__all__ = [
    "APPROVE_ROLES_BY_RISK",
    "REJECT_ROLES",
    "ROLLBACK_ROLES",
    "ROLLOUT_ROLES",
    "allowed_actions",
    "authorize_decision",
    "authorize_rollback",
    "authorize_rollout",
    "may_approve",
    "may_reject",
    "may_rollout",
    "may_rollback",
]
