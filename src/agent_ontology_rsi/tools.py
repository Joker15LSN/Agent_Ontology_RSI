"""Real Demo tools: ontology lookup, business aggregation, planning and teaming.

Every tool reads through the runtime-data seam, so the same registration works
against PostgreSQL and against the in-memory seed used by unit self-checks.
Semantic events are recorded on the shared run collector instead of being
guessed by the caller.
"""

from __future__ import annotations

import asyncio
import json
import time
from dataclasses import dataclass, field
from typing import Any

from agentscope.permission import PermissionBehavior, PermissionDecision
from agentscope.message import TextBlock
from agentscope.state import AgentState, Task
from agentscope.tool import (
    FunctionTool,
    ToolBase,
    ToolChunk,
    ToolMiddlewareBase,
)

from .contracts import SemanticEventName
from .script import DemoScript, TransientFailure
from .store import RuntimeData
from .telemetry import record_span_event

READ_ONLY_PERMISSION = PermissionDecision(
    behavior=PermissionBehavior.ALLOW,
    message="Demo 只读工具在会话内默认放行。",
)


@dataclass
class RunCollector:
    """Accumulates semantic events and the observations the run must report."""

    events: list[tuple[str, dict[str, Any]]] = field(default_factory=list)
    _cursor: int = 0
    _attempts: dict[str, int] = field(default_factory=dict)
    _revisions: dict[str, int] = field(default_factory=dict)

    def record(self, name: SemanticEventName, payload: dict[str, Any]) -> None:
        """Funnel for every semantic event: stream, trajectory and span alike."""
        self.events.append((name.value, payload))
        record_span_event(name.value, payload)

    def drain(self) -> list[tuple[str, dict[str, Any]]]:
        """Return the semantic events added since the last drain."""
        pending = self.events[self._cursor :]
        self._cursor = len(self.events)
        return pending

    def events_payload(self) -> list[dict[str, Any]]:
        """The collected events in the persisted ``{name, payload}`` shape."""
        return [{"name": name, "payload": payload} for name, payload in self.events]

    def next_attempt(self, key: str) -> int:
        self._attempts[key] = self._attempts.get(key, 0) + 1
        return self._attempts[key]

    def next_revision(self, plan_id: str) -> int:
        """The next plan revision number of one run, so revisions really count."""
        self._revisions[plan_id] = self._revisions.get(plan_id, 0) + 1
        return self._revisions[plan_id]


class TransientFailureMiddleware(ToolMiddlewareBase):
    """Retries a scripted transient failure and records ``agent.tool_retry``.

    The retry policy lives with the fault it answers: ``retry_with`` carries the
    argument correction the policy applies, and an empty overlay retries as-is.
    """

    def __init__(
        self,
        collector: RunCollector,
        failures: dict[str, TransientFailure],
        delay_ms: int = 20,
    ) -> None:
        self._collector = collector
        self._failures = failures
        self._delay_ms = delay_ms

    async def on_tool_call(self, tool: ToolBase, input_kwargs: dict[str, Any], next_handler):
        key = failure_key(tool.name, input_kwargs)
        failure = self._failures.get(key)
        arguments = dict(input_kwargs)
        for _ in range(failure.attempts if failure else 0):
            await asyncio.sleep(self._delay_ms / 1000)
            attempt = self._collector.next_attempt(key)
            corrected = {**arguments, **failure.retry_with}
            self._collector.record(
                SemanticEventName.TOOL_RETRY,
                {
                    "tool": tool.name,
                    "tool_name": tool.name,
                    "error_type": failure.error_type,
                    "attempt": attempt,
                    "attempt_num": attempt,
                    "max_attempts": failure.attempts + 1,
                    "param_diff": _param_diff(arguments, corrected),
                    "reason": "上游瞬时故障（Demo 故障注入）",
                    "recovered": True,
                },
            )
            arguments = corrected
        async for chunk in next_handler(**arguments):
            yield chunk


def _param_diff(before: dict[str, Any], after: dict[str, Any]) -> dict[str, Any]:
    """What the retry changed about the call, empty when it retries unchanged."""
    return {
        name: {"from": before.get(name), "to": value}
        for name, value in after.items()
        if not name.startswith("_") and before.get(name) != value
    }


def failure_key(tool: str, arguments: dict[str, Any]) -> str:
    stable = {
        name: value
        for name, value in arguments.items()
        if not name.startswith("_")
    }
    return f"{tool}:{json.dumps(stable, ensure_ascii=False, sort_keys=True)}"


@dataclass
class DemoTools:
    """Tool registrations bound to one run's data source and collector."""

    data: RuntimeData
    collector: RunCollector
    script: DemoScript
    _teams: dict[str, dict[str, Any]] = field(default_factory=dict)

    def build(self) -> list[ToolBase]:
        retry = [TransientFailureMiddleware(self.collector, scripted_failures(self.script))]
        # Every tool appends to the shared run collector or mutates agent state,
        # so the loop has to run them one at a time in scripted order.
        common = {
            "is_concurrency_safe": False,
            "permission": READ_ONLY_PERMISSION,
            "middlewares": retry,
        }
        return [
            FunctionTool(
                self.browse_terms,
                name="browse_terms",
                description="按关键词浏览经营本体术语，返回命中的概念标识。",
                is_read_only=True,
                **common,
            ),
            FunctionTool(
                self.resolve_semantics,
                name="resolve_semantics",
                description="解析概念标识，返回权威映射与约束。",
                is_read_only=True,
                **common,
            ),
            FunctionTool(
                self.query_contract_metric,
                name="query_contract_metric",
                description="按区域、年度与口径聚合合同额。",
                is_read_only=True,
                **common,
            ),
            FunctionTool(
                self.create_plan,
                name="create_plan",
                description="创建本次会话的执行计划。",
                is_state_injected=True,
                **common,
            ),
            FunctionTool(
                self.revise_plan,
                name="revise_plan",
                description="修订已有执行计划并记录修订原因。",
                is_state_injected=True,
                **common,
            ),
            FunctionTool(
                self.spawn_member,
                name="spawn_member",
                description="为本次复盘组建一个复核子 Agent。",
                is_state_injected=True,
                **common,
            ),
        ]

    # ------------------------------------------------------------------
    # Ontology tools
    # ------------------------------------------------------------------
    async def browse_terms(self, query: str) -> ToolChunk:
        """Browse ontology terms.

        Args:
            query (str): the keyword to browse.
        """
        started = time.perf_counter()
        result = self.data.browse_terms(query)
        latency_ms = int((time.perf_counter() - started) * 1000)
        payload = {
            "query": query,
            "returned_ids": result["returned_ids"],
            "scores": result["scores"],
            "latency_ms": latency_ms,
            "empty_hit": not result["returned_ids"],
        }
        self.collector.record(SemanticEventName.ONTOLOGY_BROWSE, payload)
        return _json_response(payload)

    async def resolve_semantics(self, concept_ids: list[str]) -> ToolChunk:
        """Resolve concepts.

        Args:
            concept_ids (list[str]): concept identifiers to resolve.
        """
        resolved = self.data.resolve_semantics(concept_ids)
        payload = {
            "concept_ids": list(concept_ids),
            "returned_mappings": resolved["mapping_ids"],
            "returned_constraints": resolved["constraint_ids"],
            "track_breakdown": resolved["track_breakdown"],
        }
        self.collector.record(SemanticEventName.ONTOLOGY_RESOLVE, payload)
        return _json_response(
            {**payload, "mappings": resolved["mappings"], "constraints": resolved["constraints"]},
        )

    async def query_contract_metric(
        self,
        region: str,
        signed_year: int,
        caliber: str,
    ) -> ToolChunk:
        """Aggregate the contract amount.

        Args:
            region (str): the sales region name.
            signed_year (int): the contract year.
            caliber (str): ``signed`` for the authoritative caliber, ``all`` to
                include uncontracted rows.
        """
        metric = self.data.contract_metric(region, int(signed_year), caliber)
        constraint = self.data.mandatory_constraint()
        applied = caliber == constraint["mandatory_caliber"]
        repair: dict[str, Any] = {}
        if not applied:
            # The compliance guard re-aggregates under the authoritative caliber
            # in the same call, so a violating read still has a usable correction.
            repaired = self.data.contract_metric(region, int(signed_year), constraint["mandatory_caliber"])
            repair = {
                "repaired_caliber": constraint["mandatory_caliber"],
                "repaired_amount_wan": repaired["amount_wan"],
                "repaired_contract_count": repaired["contract_count"],
            }
        verdict = {
            "constraint_id": constraint["constraint_id"],
            "applied": applied,
            "violation_detail": (
                None
                if applied
                else f"使用 caliber={caliber} 取数，强制口径为 {constraint['mandatory_caliber']}。"
            ),
            **repair,
        }
        self.collector.record(SemanticEventName.ONTOLOGY_RULE_APPLIED, verdict)
        return _json_response(
            {
                "region": region,
                "signed_year": int(signed_year),
                "caliber": caliber,
                "amount_wan": metric["amount_wan"],
                "contract_count": metric["contract_count"],
                **verdict,
            },
        )

    # ------------------------------------------------------------------
    # Harness tools
    # ------------------------------------------------------------------
    async def create_plan(self, tasks: list[dict], _agent_state: AgentState) -> ToolChunk:
        """Create the run plan.

        Args:
            tasks (list[dict]): plan nodes with ``id``, ``subject``,
                ``description`` and a ``depends_on`` list of earlier node ids.
        """
        _add_tasks(_agent_state, tasks, self.script)
        payload = {
            "tasks": [task.subject for task in _agent_state.tasks_context.tasks],
            **self._plan_view(_agent_state),
        }
        self.collector.record(SemanticEventName.PLAN_CREATED, payload)
        return _json_response(payload)

    async def revise_plan(
        self,
        reason: str,
        add_tasks: list[dict],
        _agent_state: AgentState,
    ) -> ToolChunk:
        """Revise the run plan.

        Args:
            reason (str): why the plan needs revision.
            add_tasks (list[dict]): plan nodes added by this revision, using the
                same shape as ``create_plan`` tasks.
        """
        _add_tasks(_agent_state, add_tasks, self.script)
        for task in _agent_state.tasks_context.tasks:
            if task.state == "pending":
                task.state = "in_progress"
                break
        payload = {
            "reason": reason,
            "revision_reason": reason,
            **self._plan_view(_agent_state),
        }
        self.collector.record(SemanticEventName.PLAN_REVISED, payload)
        return _json_response(payload)

    def _plan_view(self, state: AgentState) -> dict[str, Any]:
        """The §5.1 plan fields, read from the agent state that holds the plan."""
        nodes = [
            {
                "id": task.id,
                "subject": task.subject,
                "state": task.state,
                "depends_on": list(task.blocked_by),
            }
            for task in state.tasks_context.tasks
        ]
        known = {node["id"] for node in nodes}
        return {
            "plan_id": state.session_id,
            "plan_dag": {
                "nodes": nodes,
                "edges": [
                    {"from": dependency, "to": node["id"]}
                    for node in nodes
                    for dependency in node["depends_on"]
                    if dependency in known
                ],
            },
            "parallel_groups": _parallel_groups(nodes),
            "task_count": len(nodes),
            "revision": self.collector.next_revision(state.session_id),
        }

    async def spawn_member(
        self,
        role: str,
        agent_name: str,
        domains: list[str],
        _agent_state: AgentState,
    ) -> ToolChunk:
        """Spawn a review member for the run.

        Args:
            role (str): the responsibility of the member.
            agent_name (str): the member agent identifier.
            domains (list[str]): the business domains this member covers.
        """
        team_id = f"team-{_agent_state.session_id}"
        team = self._teams.setdefault(team_id, {"members": [], "roles": [], "domains": []})
        team["members"].append({"name": agent_name, "role": role})
        team["roles"].append(role)
        team["domains"].extend(domains)
        payload = {
            "team_id": team_id,
            "members": list(team["members"]),
            "member_count": len(team["members"]),
            "permission_inherited": True,
            "spawned_roles": list(team["roles"]),
            "domains_covered": sorted(set(team["domains"])),
            "policy_rule_id": self.data.mandatory_constraint()["constraint_id"],
        }
        self.collector.record(SemanticEventName.TEAM_SPAWNED, payload)
        return _json_response(payload)


def _json_response(payload: dict[str, Any]) -> ToolChunk:
    """One text chunk carrying the raw JSON plus the machine-readable metadata.

    AgentScope only keeps a structured result when the tool returns a
    ``ToolChunk``; any other object is stringified into the result block.
    """
    return ToolChunk(
        content=[TextBlock(text=json.dumps(payload, ensure_ascii=False))],
        metadata=dict(payload),
    )


def scripted_failures(script: DemoScript) -> dict[str, TransientFailure]:
    return {
        failure_key(step.tool, step.tool_input): step.transient
        for step in script.steps
        if step.transient is not None
    }


def _add_tasks(state: AgentState, items: list[dict], script: DemoScript) -> None:
    """Materialize scripted plan nodes as tasks of the agent state."""
    for item in items:
        state.tasks_context.tasks.append(
            Task(
                id=str(item.get("id") or f"node-{len(state.tasks_context.tasks) + 1}"),
                subject=str(item.get("subject") or ""),
                description=str(item.get("description") or ""),
                metadata={"scenario": script.scenario},
                owner=script.script_version,
                blocked_by=[str(dep) for dep in (item.get("depends_on") or [])],
            ),
        )


def _parallel_groups(nodes: list[dict[str, Any]]) -> list[list[str]]:
    """Topological waves of the plan: the node sets that could run in parallel."""
    known = {node["id"] for node in nodes}
    remaining = list(nodes)
    placed: set[str] = set()
    waves: list[list[str]] = []
    while remaining:
        wave = [
            node["id"]
            for node in remaining
            if all(dep not in known or dep in placed for dep in node["depends_on"])
        ] or [node["id"] for node in remaining]  # the script parser rejects cycles
        waves.append(wave)
        placed.update(wave)
        remaining = [node for node in remaining if node["id"] not in placed]
    return waves
