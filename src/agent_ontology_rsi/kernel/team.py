"""The team route: a member inherits the parent grant and can only ever hold less.

``team.yaml`` registers roles as *restrictions*.  :class:`TeamRouter` applies one by
deriving a child :class:`~agent_ontology_rsi.kernel.permissions.Grant` through
:func:`~agent_ontology_rsi.kernel.permissions.narrow_grant`, so a member's authority is
the parent's tools minus the template's deny list and the parent's domains minus the
template's drops — never a fresh grant the template could ask for.  Anything a template
names that the parent does not hold is reported in ``widening_rejected`` instead of
being applied, and :class:`TeamCapacity` stops a run from spawning past ``max_members``.

The narrowing has a real consumer rather than only a log line: :meth:`TeamRouter.check`
answers a member's tool call with the member's own :class:`PermissionEngine`, which is
built from the very :class:`PermissionContext` the member agent's ``AgentState`` would
carry.  A denied tool is therefore refused twice over — it is absent from the member's
registration set and its context denies it by name.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping, Sequence

from agentscope.permission import PermissionBehavior, PermissionDecision, PermissionEngine

from ..contracts import KernelEventName
from ..tools import RunCollector
from .assets import HarnessAssets, PolicyAssemblyError
from .permissions import Grant, Narrowing, kernel_decision, narrow_grant, permission_context


class TeamCapacity(PolicyAssemblyError):
    """The run asked for more members than team-v1 allows."""


@dataclass
class Member:
    """One spawned member: the grant it holds and the engine that enforces it."""

    name: str
    role: str
    narrowing: Narrowing
    engine: PermissionEngine

    @property
    def grant(self) -> Grant:
        return self.narrowing.grant

    def may_call(self, tool: str) -> bool:
        return tool in self.grant.scope.tools

    def describe(self) -> dict[str, Any]:
        return {"name": self.name, "role": self.role, **self.narrowing.describe()}


class TeamRouter:
    """Spawns members for one run and answers permission questions about them."""

    def __init__(
        self,
        *,
        assets: HarnessAssets,
        parent: Grant,
        collector: RunCollector | None = None,
        record_events: bool = False,
    ) -> None:
        policy = assets.policy("multi_agent_team")
        self._assets = assets
        self._parent = parent
        self._collector = collector
        self._record = record_events and bool(collector)
        self._max_members = int(policy.get("max_members") or 0)
        self._allowed_roles = tuple(str(role) for role in policy.get("allowed_roles") or [])
        self.members: dict[str, Member] = {}

    @property
    def roles(self) -> tuple[str, ...]:
        return self._allowed_roles

    def spawn(
        self,
        *,
        role: str,
        member: str,
        domains: Sequence[str] = (),
        narrow: Mapping[str, Any] | None = None,
        parent_scope_hash: str = "",
    ) -> Narrowing:
        """Derive one member grant from the parent's and register the member."""
        if role not in self._allowed_roles:
            raise TeamCapacity(f"role {role!r} is not an allowed team template in team-v1")
        if self._max_members and len(self.members) >= self._max_members:
            raise TeamCapacity(f"team-v1 allows {self._max_members} members, run already spawned {len(self.members)}")
        requested = narrow or {}
        narrowing = narrow_grant(
            self._assets,
            self._parent,
            role=role,
            member=member,
            domains=domains or tuple(str(item) for item in requested.get("domains") or []),
            deny_tools=tuple(str(item) for item in requested.get("deny_tools") or []),
            parent_scope_hash=parent_scope_hash,
        )
        self.members[member or role] = Member(
            name=member or role,
            role=role,
            narrowing=narrowing,
            engine=PermissionEngine(permission_context(narrowing.grant)),
        )
        if self._record and self._collector is not None:
            self._collector.record(KernelEventName.PERMISSION_NARROWED, narrowing.describe())
        return narrowing

    async def check(self, member: str, tool: Any, arguments: Mapping[str, Any]) -> PermissionDecision:
        """The member's own verdict for one call, or a refusal if it never held the tool."""
        entry = self.members.get(member)
        if entry is None:
            return PermissionDecision(
                behavior=PermissionBehavior.DENY,
                message=f"子 Agent {member!r} 未由本次运行组队。",
                decision_reason="team-v1: member not spawned",
            )
        override = kernel_decision(
            entry.grant,
            str(getattr(tool, "name", tool)),
            arguments,
            denied=entry.narrowing.denied_tools,
        )
        if override is not None:
            return override
        return await entry.engine.check_permission(tool, dict(arguments))

    def summary(self) -> dict[str, Any]:
        return {
            "member_count": len(self.members),
            "members": [item.describe() for item in self.members.values()],
            "parent_scope_hash": self._parent.scope_hash,
        }
