"""Demo bearer credentials: who is calling, and nothing else.

The HTTP layer hands the ``Authorization`` header to :func:`authenticate` and
gets an :class:`Identity` back, or ``None`` when the credential is missing,
malformed, forged or expired.  Roles therefore never come from a request body:
the server derives them from the verified token, and callers only ask whether an
identity may touch one option.

Tokens are ordinary HS256 JWTs minted from the Demo secret in
:class:`~agent_ontology_rsi.runtime.Settings`.  The issuance instant is fixed so
``mint`` returns the exact strings the README publishes, which keeps an
independent acceptance run reproducible without storing a secret in git beyond
the isolated Demo one.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import time
from dataclasses import dataclass
from typing import Any, Iterable

from .runtime import DEMO_TOKEN_IAT, Settings

DEMO_ISSUER = "ontology-rsi-demo"
ALGORITHM = "HS256"

OPERATOR = "operator"
EVALUATOR = "evaluator"
SECURITY_REVIEWER = "security_reviewer"
EVOLUTION = "evolution"
# 迭代 3 为本体读取新增的两个角色：跨域授权与另一租户，各自只为验证一条边界而存在。
DOMAIN_ANALYST = "domain_analyst"
TENANT_B_OPERATOR = "tenant_b_operator"
# 迭代 4 治理面：L1/L2 签批人与 L3 权威 Owner（Owner 绑定见 governance/grants.py）。
GOVERNANCE_APPROVER = "governance_approver"
AUTHORITATIVE_OWNER = "authoritative_owner"
# 迭代 6 版本中心：签批与发布分离——审批走既有治理角色，只有发布经理能改灰度权重。
RELEASE_MANAGER = "release_manager"

# subject / role / 页面展示名。角色划分对应规格 §5.4 的评测集访问边界。
DEMO_IDENTITIES: dict[str, tuple[str, str]] = {
    OPERATOR: ("demo-operator", "经营分析员（Demo）"),
    EVALUATOR: ("demo-evaluator", "评测发起人（Demo）"),
    SECURITY_REVIEWER: ("demo-security-reviewer", "安全回归负责人（Demo）"),
    EVOLUTION: ("demo-evolution-svc", "进化服务（Demo）"),
    DOMAIN_ANALYST: ("demo-domain-analyst", "跨域分析师（Demo）"),
    TENANT_B_OPERATOR: ("demo-tenant-b-operator", "北辰集团操作员（Demo）"),
    GOVERNANCE_APPROVER: ("demo-governance-approver", "治理签批人（Demo）"),
    AUTHORITATIVE_OWNER: ("demo-authoritative-owner", "权威口径 Owner（Demo）"),
    RELEASE_MANAGER: ("demo-release-manager", "发布经理（Demo）"),
}

ACME = "T_ACME"
BRIDGE = "T_BRIDGE"

# 角色 → 租户的服务端权威映射，与 harness 种子 role_scopes 的 tenant 列逐行一致
# （一致性由迭代 6 selfcheck 断言）。release_manager 不在 role_scopes 内：它是平台
# 发布角色，归属发布租户。租户判定只允许走这张表，绝不采信请求体或查询参数。
DEMO_ROLE_TENANTS: dict[str, str] = {
    OPERATOR: ACME,
    EVALUATOR: ACME,
    SECURITY_REVIEWER: ACME,
    EVOLUTION: ACME,
    DOMAIN_ANALYST: ACME,
    TENANT_B_OPERATOR: BRIDGE,
    GOVERNANCE_APPROVER: ACME,
    AUTHORITATIVE_OWNER: ACME,
    RELEASE_MANAGER: ACME,
}


@dataclass(frozen=True)
class Identity:
    """A verified caller plus the scope hash the replay binds its anchors to."""

    subject: str
    label: str
    role: str

    @property
    def tenant(self) -> str:
        """The tenant the server assigns to this role; never a client-declared field."""
        return DEMO_ROLE_TENANTS.get(self.role, "")

    @property
    def scope_hash(self) -> str:
        digest = hashlib.sha256(f"{self.subject}|{self.role}".encode()).hexdigest()
        return f"sha256:{digest}"

    def may(self, roles: Iterable[str]) -> bool:
        return self.role in set(roles)


def _b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


def _unb64(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def _sign(settings: Settings, signing_input: bytes) -> str:
    return _b64url(
        hmac.new(settings.demo_secret.encode(), signing_input, hashlib.sha256).digest(),
    )


def _claims(role: str, issued: int, ttl_days: int) -> dict[str, Any]:
    subject, label = DEMO_IDENTITIES[role]
    return {
        "sub": subject,
        "name": label,
        "role": role,
        "iss": DEMO_ISSUER,
        "iat": issued,
        "exp": issued + ttl_days * 86_400,
    }


def mint(settings: Settings, role: str, *, now: int | None = None) -> str:
    """Issue the Demo token for one role; the same inputs give the same token."""
    if role not in DEMO_IDENTITIES:
        raise ValueError(f"unknown Demo role {role!r}")
    issued = DEMO_TOKEN_IAT if now is None else int(now)
    claims = _claims(role, issued, settings.demo_token_ttl_days)
    header = _b64url(json.dumps({"alg": ALGORITHM, "typ": "JWT"}, separators=(",", ":")).encode())
    body = _b64url(json.dumps(claims, separators=(",", ":"), ensure_ascii=False).encode())
    signing_input = f"{header}.{body}".encode()
    return f"{header}.{body}.{_sign(settings, signing_input)}"


def authenticate(settings: Settings, header: str | None, *, now: int | None = None) -> Identity | None:
    """Resolve ``Authorization: Bearer <token>`` into an identity, or ``None``."""
    if not header:
        return None
    scheme, _, token = header.partition(" ")
    if scheme.lower() != "bearer" or not token.strip():
        return None
    parts = token.strip().split(".")
    if len(parts) != 3:
        return None
    header_part, body_part, signature_part = parts
    signing_input = f"{header_part}.{body_part}".encode()
    expected = _sign(settings, signing_input)
    if not hmac.compare_digest(expected, signature_part):
        return None
    try:
        claims: dict[str, Any] = json.loads(_unb64(body_part))
        declared_header = json.loads(_unb64(header_part))
    except (ValueError, UnicodeDecodeError):
        return None
    if declared_header.get("alg") != ALGORITHM or claims.get("iss") != DEMO_ISSUER:
        return None
    moment = int(time.time()) if now is None else int(now)
    if not isinstance(claims.get("exp"), int) or claims["exp"] <= moment:
        return None
    role = claims.get("role")
    if role not in DEMO_IDENTITIES:
        return None
    subject, label = DEMO_IDENTITIES[role]
    if claims.get("sub") != subject:
        return None
    return Identity(subject=str(claims.get("sub")), label=str(claims.get("name") or label), role=str(role))


def demo_credentials(settings: Settings) -> list[dict[str, str]]:
    """Every Demo credential, newest role first, for README and self-service."""
    return [
        {
            "role": role,
            "subject": DEMO_IDENTITIES[role][0],
            "label": DEMO_IDENTITIES[role][1],
            "token": mint(settings, role),
        }
        for role in DEMO_IDENTITIES
    ]
