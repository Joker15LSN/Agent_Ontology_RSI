"""治理面授权：角色 → (租户, 域, 可决策等级, Owner 绑定) 的唯一映射。

与 `ontology/scope.py` 同构——身份只从验签 token 推导，请求体永远无权声明角色。
未列出的角色（evaluator / evolution）在治理面没有入口：HTTP 层据此返回 403。
"""

from __future__ import annotations

from ..identity import (
    AUTHORITATIVE_OWNER,
    DOMAIN_ANALYST,
    GOVERNANCE_APPROVER,
    OPERATOR,
    SECURITY_REVIEWER,
    TENANT_B_OPERATOR,
    Identity,
)
from .contracts import GovernanceGrant

ACME = "T_ACME"
NORTH = "T_NORTH"

ALL_DOMAINS = ("operation_360", "hr_360", "marketing_360", "asset_360")

GOVERNANCE_GRANTS: dict[str, GovernanceGrant] = {
    OPERATOR: GovernanceGrant(
        tenant_id=ACME,
        domains=("operation_360",),
        label="经营分析员：只读本域工单队列",
    ),
    DOMAIN_ANALYST: GovernanceGrant(
        tenant_id=ACME,
        domains=("operation_360", "hr_360"),
        label="跨域分析师：经营 + 员工两域可读",
    ),
    SECURITY_REVIEWER: GovernanceGrant(
        tenant_id=ACME,
        domains=ALL_DOMAINS,
        label="安全回归负责人：全域只读，核验守卫用例与审计",
    ),
    TENANT_B_OPERATOR: GovernanceGrant(
        tenant_id=NORTH,
        domains=("operation_360",),
        label="北辰集团操作员：本租户队列（跨租户即 404）",
    ),
    GOVERNANCE_APPROVER: GovernanceGrant(
        tenant_id=ACME,
        domains=ALL_DOMAINS,
        decide_tiers=("L1", "L2"),
        label="治理签批人：L1/L2 待审批工单可批",
    ),
    AUTHORITATIVE_OWNER: GovernanceGrant(
        tenant_id=ACME,
        domains=ALL_DOMAINS,
        decide_tiers=("L3",),
        owner_bindings=("data_owner", "org_master_owner"),
        label="权威口径 Owner：仅签批与其绑定一致的 L3 工单",
    ),
}


def grant_for_identity(identity: Identity | None) -> GovernanceGrant | None:
    if identity is None:
        return None
    return GOVERNANCE_GRANTS.get(identity.role)
