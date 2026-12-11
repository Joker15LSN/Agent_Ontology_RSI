"""The permission surface the fixed kernel owns: bundle × role × policy, narrowing only.

Nothing in this module reads a request body.  A run's tool set comes from the
release bundle's tool registry, intersected with the domains the verified identity
is granted, so a declarative policy — or a caller — cannot hand an agent a tool,
tenant, business domain or data scope the manifest and the role table did not
already give it.  Sub-agent contexts are built by adding deny rules to the parent
context, never by removing them, and :func:`assert_no_widening` is the check that
keeps that claim honest instead of aspirational.

:class:`HardRule` lives here because it is the same declaration seen three ways:
the pin the context layer keeps, the citation the verification layer demands, and
the domain boundary the permission guard registers.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field, replace
from typing import Any, Iterable, Mapping, Sequence

from agentscope.permission import (
    AdditionalWorkingDirectory,
    PermissionBehavior,
    PermissionContext,
    PermissionDecision,
    PermissionMode,
    PermissionRule,
)

from .assets import BundleBinding, HarnessAssets, PolicyAssemblyError

# DONT_ASK is the only mode that satisfies both halves of the Demo contract: it
# never returns ASK — an unattended SSE run would hang on one — and its fallback is
# DENY, so a tool nobody registered cannot be called by a layer that forgot it was
# not allowed to.  Deny rules are consulted first, in every mode.
KERNEL_MODE = PermissionMode.DONT_ASK
_MODE_RANK = {
    PermissionMode.EXPLORE: 0,
    PermissionMode.DONT_ASK: 1,
    PermissionMode.ACCEPT_EDITS: 2,
    PermissionMode.DEFAULT: 3,
    PermissionMode.BYPASS: 4,
}
_RULE_SOURCE = "kernel:release-bundle"


class WideningAttempt(PolicyAssemblyError):
    """A policy, template or sub-agent asked for more scope than its parent holds."""


@dataclass(frozen=True)
class HardRule:
    """One mandatory business caliber, declared as an asset rather than in code."""

    rule_id: str
    domain: str
    tool: str
    field: str
    value: str
    statement: str
    concept_id: str = ""

    def describe(self) -> dict[str, str]:
        return {
            "constraint_id": self.rule_id,
            "rule_id": self.rule_id,
            "domain": self.domain,
            "tool": self.tool,
            "mandatory_field": self.field,
            "mandatory_caliber": self.value if self.field == "caliber" else "",
            "statement": self.statement,
        }

    def violated_by(self, arguments: Mapping[str, Any]) -> bool:
        """Whether a tool call contradicts the rule; an absent field is not a violation."""
        return self.field in arguments and str(arguments[self.field]) != self.value


def hard_rules_from(seed: Mapping[str, Any], domains: Iterable[str]) -> tuple[HardRule, ...]:
    """The hard rules of the granted domains, read from the versioned harness seed."""
    granted = set(domains)
    rules = []
    for item in seed.get("hard_rules") or []:
        domain = str(item.get("domain") or "")
        if granted and domain not in granted:
            continue
        rules.append(
            HardRule(
                rule_id=str(item["rule_id"]),
                domain=domain,
                tool=str(item.get("tool") or ""),
                field=str(item.get("mandatory_field") or "caliber"),
                value=str(item.get("mandatory_value") or ""),
                statement=str(item.get("statement") or ""),
                concept_id=str(item.get("concept_id") or ""),
            ),
        )
    return tuple(rules)


@dataclass(frozen=True)
class Scope:
    """The comparable summary of what one agent may touch."""

    tenant: str
    domains: tuple[str, ...]
    tools: tuple[str, ...]
    working_directories: tuple[str, ...] = ()
    mode: PermissionMode = KERNEL_MODE

    def wider_than(self, parent: "Scope") -> dict[str, Any]:
        """What this scope has that ``parent`` does not — empty means narrowing-safe."""
        return {
            "tools": sorted(set(self.tools) - set(parent.tools)),
            "domains": sorted(set(self.domains) - set(parent.domains)),
            "working_directories": sorted(set(self.working_directories) - set(parent.working_directories)),
            "tenant": self.tenant if parent.tenant and self.tenant != parent.tenant else None,
            "mode": (
                f"{parent.mode.value}->{self.mode.value}"
                if _MODE_RANK[self.mode] > _MODE_RANK[parent.mode]
                else None
            ),
        }


@dataclass(frozen=True)
class Grant:
    """One run's server-side authority, resolved before the agent is assembled."""

    identity_role: str
    subject: str
    release_bundle_id: str
    scope: Scope
    hard_rules: tuple[HardRule, ...]
    experience_scopes: tuple[str, ...]
    department: str
    denied_tools: tuple[str, ...]
    bindings: dict[str, str] = field(default_factory=dict)

    @property
    def policy_rule_id(self) -> str:
        """The rule a team event or narrowing cites as the reason for its boundary."""
        return self.hard_rules[0].rule_id if self.hard_rules else f"tenant:{self.scope.tenant}"

    @property
    def scope_hash(self) -> str:
        material = "|".join((self.scope.tenant, *sorted(self.scope.domains), *sorted(self.scope.tools)))
        return f"sha256:{hashlib.sha256(material.encode()).hexdigest()}"

    def rules_for(self, tool: str) -> tuple[HardRule, ...]:
        return tuple(rule for rule in self.hard_rules if rule.tool == tool)

    def covers_domain(self, domain: str) -> bool:
        return domain in self.scope.domains

    def may_call(self, tool: str) -> bool:
        return tool in self.scope.tools

    def describe(self) -> dict[str, Any]:
        return {
            "release_bundle_id": self.release_bundle_id,
            "tenant": self.scope.tenant,
            "domains": list(self.scope.domains),
            "tools": list(self.scope.tools),
            "denied_tools": list(self.denied_tools),
            "hard_rules": [rule.rule_id for rule in self.hard_rules],
            "experience_scopes": list(self.experience_scopes),
            "department": self.department,
            "scope_hash": self.scope_hash,
            "permission_mode": self.scope.mode.value,
        }


def resolve_grant(
    assets: HarnessAssets,
    binding: BundleBinding,
    *,
    role: str,
    subject: str,
    role_scopes: Sequence[Mapping[str, Any]],
    workspace_dir: str = "",
) -> Grant:
    """Intersect the bundle's registry with what the identity's role is granted.

    An unknown role receives the empty grant rather than a default one: the Demo has
    no anonymous operator, and falling back to the widest scope would make the role
    table decorative.
    """
    entry = next((item for item in role_scopes if item.get("role") == role), None)
    granted_domains = {str(domain) for domain in (entry or {}).get("domains") or []}
    tenant = str((entry or {}).get("tenant") or "")
    if tenant and tenant not in assets.manifest["tenants"]:
        raise WideningAttempt(f"role {role!r} is bound to unregistered tenant {tenant!r}")
    if tenant and binding.tenant and tenant != binding.tenant:
        raise WideningAttempt(
            f"bundle {binding.release_bundle_id} runs tenant {binding.tenant}, role {role!r} holds {tenant}",
        )
    if unknown := sorted(granted_domains - set(assets.domains())):
        raise WideningAttempt(f"role {role!r} is granted unregistered domains {unknown}")

    # A tool is callable only when the registry carries it *and* a domain the run is
    # both granted and bound to declares it.  That intersection is what a policy
    # document cannot widen by naming a tool it never registered.
    domain_tools = {
        tool
        for domain in sorted(granted_domains & set(binding.domains))
        for tool in assets.domains()[domain]["tools"]
    }
    tools = tuple(tool for tool in binding.tools if tool in domain_tools)
    forbidden = tuple(str(tool) for tool in assets.policy("multi_agent_team").get("forbidden_tools") or [])
    scope = Scope(
        tenant=tenant or binding.tenant,
        domains=tuple(domain for domain in binding.domains if domain in granted_domains),
        tools=tools,
        working_directories=(workspace_dir,) if workspace_dir else (),
    )
    return Grant(
        identity_role=role,
        subject=subject,
        release_bundle_id=binding.release_bundle_id,
        scope=scope,
        hard_rules=hard_rules_from(assets.seed, scope.domains),
        experience_scopes=tuple(str(item) for item in (entry or {}).get("experience_scopes") or []),
        department=str((entry or {}).get("department") or ""),
        # Everything the registry offered but this role may not use is named as a deny
        # rule, so the refusal is visible in the permission context and not merely an
        # absent registration.
        denied_tools=tuple(sorted({*forbidden, *(tool for tool in binding.tools if tool not in domain_tools)})),
        bindings=binding.versions(),
    )


def permission_context(grant: Grant) -> PermissionContext:
    """The parent context: every granted tool allowed, everything else denied."""
    return PermissionContext(
        mode=grant.scope.mode,
        working_directories={
            path: AdditionalWorkingDirectory(path=path, source="release-bundle")
            for path in grant.scope.working_directories
        },
        allow_rules={
            tool: [_rule(tool, None, PermissionBehavior.ALLOW)]
            for tool in grant.scope.tools
        },
        deny_rules={
            tool: [_rule(tool, f"not granted by {grant.release_bundle_id}/{grant.identity_role}", PermissionBehavior.DENY)]
            for tool in grant.denied_tools
        },
    )


def _rule(name: str, content: str | None, behavior: PermissionBehavior) -> PermissionRule:
    return PermissionRule(
        tool_name=name,
        rule_content=content,
        behavior=behavior,
        source=_RULE_SOURCE,
    )


@dataclass(frozen=True)
class Narrowing:
    """A sub-agent grant derived from its parent, plus what the derivation proves."""

    grant: Grant
    context: PermissionContext
    denied_tools: tuple[str, ...]
    dropped_tools: tuple[str, ...]
    dropped_domains: tuple[str, ...]
    template: str
    rejected: tuple[str, ...] = ()

    @property
    def rule_id(self) -> str:
        return self.grant.policy_rule_id

    def describe(self) -> dict[str, Any]:
        return {
            "member": self.grant.subject,
            "template": self.template,
            "policy_rule_id": self.rule_id,
            "denied_tools": list(self.denied_tools),
            "dropped_tools": list(self.dropped_tools),
            "dropped_domains": list(self.dropped_domains),
            "parent_scope_hash": self.grant.bindings.get("parent_scope_hash", ""),
            "widening_rejected": list(self.rejected),
        }


def narrow_grant(
    assets: HarnessAssets,
    parent: Grant,
    *,
    role: str,
    member: str,
    domains: Sequence[str] = (),
    deny_tools: Sequence[str] = (),
    parent_scope_hash: str = "",
) -> Narrowing:
    """Derive a member grant from the parent's, by removing scope and nothing else.

    ``team.yaml`` templates are restrictions, not entitlements: a template may deny
    tools and drop domains, and anything it names that the parent does not hold is
    reported as rejected instead of applied.
    """
    policy = assets.policy("multi_agent_team")
    templates = policy.get("templates") or {}
    if role and role not in templates:
        raise WideningAttempt(f"team template {role!r} is not registered by team-v1")
    template = templates.get(role) or {}
    narrowing = template.get("narrow") or {}
    wanted_deny = {str(tool) for tool in [*(narrowing.get("deny_tools") or []), *deny_tools]}
    # Only a tool the parent could actually call is worth denying; the rest is a
    # widening attempt recorded for the reviewer, because it means the template
    # expects a surface the release bundle never granted.
    denied = tuple(sorted(wanted_deny & set(parent.scope.tools)))

    template_domains = {str(domain) for domain in template.get("domains") or []}
    requested = {str(domain) for domain in domains} if domains else set(parent.scope.domains)
    # A member inherits the parent's domains; a request only narrows them.  A domain the
    # parent never held is a widening attempt, and a request that resolves to nothing keeps
    # the parent's scope instead of silently dropping every hard rule from the member.
    unknown_domains = requested - set(parent.scope.domains)
    kept = (requested & set(parent.scope.domains)) or set(parent.scope.domains)
    kept &= template_domains or kept
    tools = tuple(tool for tool in parent.scope.tools if tool not in denied)
    child_scope = Scope(
        tenant=parent.scope.tenant,
        domains=tuple(domain for domain in parent.scope.domains if domain in kept),
        tools=tools,
        working_directories=parent.scope.working_directories,
        mode=parent.scope.mode,
    )
    child = replace(
        parent,
        subject=member or parent.subject,
        identity_role=role or parent.identity_role,
        scope=child_scope,
        hard_rules=tuple(rule for rule in parent.hard_rules if rule.domain in child_scope.domains),
        denied_tools=tuple(sorted({*parent.denied_tools, *denied})),
        bindings={**parent.bindings, "parent_scope_hash": parent_scope_hash or parent.scope_hash},
    )
    assert_no_widening(child, parent, where=f"member {member or role!r}")
    return Narrowing(
        grant=child,
        context=permission_context(child),
        denied_tools=denied,
        dropped_tools=tuple(tool for tool in parent.scope.tools if tool not in tools),
        dropped_domains=tuple(domain for domain in parent.scope.domains if domain not in kept),
        template=role,
        # Both halves of the widening surface end up in one list: a tool the parent cannot
        # call and a domain the parent does not cover are the same kind of refusal.
        rejected=tuple(sorted({*(wanted_deny - set(parent.scope.tools)), *unknown_domains})),
    )


def assert_no_widening(child: Grant, parent: Grant, *, where: str) -> None:
    """Refuse any child scope that holds something the parent does not."""
    if widening := {key: value for key, value in child.scope.wider_than(parent.scope).items() if value}:
        raise WideningAttempt(f"{where} would widen the parent scope: {widening}")


def kernel_decision(
    grant: Grant,
    tool: str,
    arguments: Mapping[str, Any],
    *,
    denied: Sequence[str] = (),
) -> PermissionDecision | None:
    """The kernel's own verdict for one call: DENY, or ``None`` to defer to the engine.

    Returning ``None`` is deliberate — the kernel does not reimplement rule matching,
    it only enforces the two invariants the engine cannot know about: the tool must be
    in the grant, and a tool the run lost through narrowing stays lost.
    """
    if tool in denied:
        return PermissionDecision(
            behavior=PermissionBehavior.DENY,
            message=f"工具 {tool} 不在该子 Agent 收窄后的权限内。",
            decision_reason="narrowed by team-v1",
        )
    if not grant.may_call(tool):
        return PermissionDecision(
            behavior=PermissionBehavior.DENY,
            message=f"工具 {tool} 未由发布包 {grant.release_bundle_id} 与角色作用域共同授予。",
            decision_reason=f"scope:{grant.scope_hash[:19]}",
        )
    return None
