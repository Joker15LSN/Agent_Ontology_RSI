"""Server-side authority for one ontology read: who is calling, over which slice.

Nothing in this module reads a request.  The HTTP and MCP layers hand in an
:class:`~agent_ontology_rsi.identity.Identity` that :func:`authenticate` already
verified, plus the *slice* the caller asked to look at, and get a
:class:`~agent_ontology_rsi.ontology.contracts.Scope` back.  Tenant, business
domains, ACL tags and the ontology version are all resolved here, so a caller can
move in time but never sideways into another tenant or an ungranted domain.

The ontology version comes from the adapter's release anchor (the seeded
``ontology.release`` row), which mirrors ``app.release_bundle`` — the same
read-only-binding rule the workbench already follows for D01 assets.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from ..identity import Identity
from ..runtime import Settings, clock_now
from .contracts import InvalidFilter, Scope, ScopeForbidden, Slice, parse_instant

OPERATOR = "operator"
DOMAIN_ANALYST = "domain_analyst"
TENANT_B_OPERATOR = "tenant_b_operator"

ACME = "T_ACME"
NORTH = "T_NORTH"


@dataclass(frozen=True)
class RoleGrant:
    """What one Demo role may read when its token verifies.

    ``domains`` is the whole catalog of business domains the role can see, and
    ``acl_tags`` feeds the row-level ACL predicate for guarded rows such as the
    cost permission boundary.  A role absent from :data:`ROLE_GRANTS` simply has
    no ontology read: that is the answer for evaluator, security_reviewer and the
    evolution service, whose credentials exist for other interfaces.
    """

    tenant_id: str
    domains: tuple[str, ...]
    acl_tags: tuple[str, ...] = ()
    label: str = ""


ROLE_GRANTS: dict[str, RoleGrant] = {
    OPERATOR: RoleGrant(
        tenant_id=ACME,
        domains=("operation_360",),
        label="经营分析员：只读经营 360",
    ),
    DOMAIN_ANALYST: RoleGrant(
        tenant_id=ACME,
        domains=("operation_360", "hr_360"),
        acl_tags=("finance_reader", "hr_cost_reader"),
        label="跨域分析师：经营 + 员工 360，带成本读取标签",
    ),
    TENANT_B_OPERATOR: RoleGrant(
        tenant_id=NORTH,
        domains=("operation_360",),
        label="北辰集团操作员：另一租户的经营 360",
    ),
}


def grant_for(role: str) -> RoleGrant:
    grant = ROLE_GRANTS.get(role)
    if grant is None:
        raise ScopeForbidden(f"角色 {role} 未获得本体读取授权。")
    return grant


def resolve_slice(settings: Settings, *, as_of: str | None, known_at: str | None) -> Slice:
    """Close the temporal window a read runs under, defaulting to the trusted Demo clock.

    Both bounds are the *only* slice inputs a caller may supply, and each one is
    validated by :func:`parse_instant` — unbounded, naive or absurd years are
    rejected before any query is planned.
    """
    moment = clock_now(settings)
    as_of_instant = parse_instant(as_of, name="as_of", fallback=moment)
    known_at_instant = parse_instant(known_at, name="known_at", fallback=moment)
    return Slice(as_of=as_of_instant, known_at=known_at_instant)


@dataclass(frozen=True)
class Release:
    """The ontology version anchor an adapter serves: never request-supplied."""

    ontology_ver: str
    release_bundle_id: str
    superseded_ver: str = ""
    seeded_at: datetime | None = None


def scope_for(
    settings: Settings,
    identity: Identity,
    *,
    release: Release,
    as_of: str | None = None,
    known_at: str | None = None,
) -> Scope:
    """The one entry the adapters call: identity in, :class:`Scope` out.

    Raises :class:`ScopeForbidden` for an ungranted role and :class:`InvalidFilter`
    for a malformed slice bound, which is how the HTTP layer reaches 403 and 422.
    """
    grant = grant_for(identity.role)
    if not release.ontology_ver:
        raise InvalidFilter("本体读取没有可用的版本锚点，请先执行 bootstrap。")
    return Scope(
        subject=identity.subject,
        role=identity.role,
        tenant_id=grant.tenant_id,
        domains=grant.domains,
        ontology_ver=release.ontology_ver,
        slice=resolve_slice(settings, as_of=as_of, known_at=known_at),
        acl_tags=grant.acl_tags,
    )
