"""The kernel middlewares that give the versioned assets their effect.

Each class here binds one policy document to one AgentScope seam; the seam names are
what ``manifest.json`` registers, so an acceptance run can point at a component and
see where its rules are enforced:

* :class:`PromptAssembly` — ``on_system_prompt`` (reasoning_strategy, planning)
* :class:`RuleComplianceMiddleware` — ``on_acting`` (tool_execution)
* :class:`RetrievalPolicy` — ``on_acting`` (ontology_retrieval)
* :class:`HardRulePinning` — ``on_compress_context`` (context_engineering)
* :class:`RuntimeBudget` — ``on_model_call`` (runtime_control)
* :class:`PermissionGuard` — ``on_check_permission`` (tool_selection, multi_agent_team)

Two invariants are enforced structurally rather than by convention.  No middleware
here may contribute a tool: :func:`policy_middlewares` refuses an assembly whose
members implement a non-empty ``list_tools``, because a middleware that could add
tools would be a wider surface than any release bundle declares.  And the permission
guard answers only ALLOW or DENY — an ASK would park a Demo run waiting for a user who
does not exist.
"""

from __future__ import annotations

import json
import time
from typing import Any, Mapping, Sequence

from agentscope.agent import Agent
from agentscope.message import TextBlock, ToolCallBlock
from agentscope.middleware import MiddlewareBase
from agentscope.permission import PermissionDecision
from agentscope.tool import ToolResponse

from ..contracts import SemanticEventName
from ..tools import RunCollector
from .assets import BundleBinding, HarnessAssets, PolicyAssemblyError, assert_kernel_invariants
from .permissions import Grant, kernel_decision
from .verification import RunEvidence

RETRIEVAL_TOOLS = ("browse_terms", "resolve_semantics")
# The §5.1 check identifier for the caliber guard; it moves with harness_version.
CALIBER_CHECK_ID = "caliber-compliance-v1"


class RunBudgetExceeded(RuntimeError):
    """The run passed a ceiling the runtime-control policy declared."""


def _payload_of(response: ToolResponse) -> dict[str, Any]:
    for block in response.content:
        text = getattr(block, "text", "")
        try:
            parsed = json.loads(text)
        except (TypeError, ValueError):
            continue
        if isinstance(parsed, dict):
            return parsed
    return dict(response.metadata or {})


def _arguments(raw: Any) -> dict[str, Any]:
    if isinstance(raw, Mapping):
        return dict(raw)
    try:
        parsed = json.loads(raw or "{}")
    except (TypeError, ValueError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _text_block(payload: Mapping[str, Any]) -> TextBlock:
    return TextBlock(text=json.dumps(dict(payload), ensure_ascii=False))


class RuleComplianceMiddleware(MiddlewareBase):
    """tool_execution: the §5.1 ``evaluation.rule_violation`` comes from the real result.

    A business read reports its own caliber verdict, so the kernel records what happened
    rather than deciding it — and files the violation in the run's evidence ledger, which
    is what lets :class:`~agent_ontology_rsi.kernel.verification.AnswerGate` require the
    corrected reading to appear in the answer.
    """

    def __init__(self, collector: RunCollector, evidence: RunEvidence | None = None) -> None:
        self._collector = collector
        self._evidence = evidence

    async def on_acting(self, agent: Agent, input_kwargs: dict, next_handler):
        del agent
        tool_call = input_kwargs.get("tool_call")
        final: ToolResponse | None = None
        async for chunk in next_handler(**input_kwargs):
            if isinstance(chunk, ToolResponse):
                final = chunk
            else:
                yield chunk
        if final is not None:
            self._evaluate(tool_call, final)
            yield final

    def _evaluate(self, tool_call: Any, response: ToolResponse) -> None:
        metadata = response.metadata or _payload_of(response)
        if metadata.get("applied") is not False:
            return
        name = tool_call.name if isinstance(tool_call, ToolCallBlock) else str(tool_call or "")
        call_id = tool_call.id if isinstance(tool_call, ToolCallBlock) else ""
        # Any ``repaired_*`` field means the read carried its own correction under the
        # authoritative caliber, whichever metric the violating tool aggregates.
        repaired = {key: value for key, value in metadata.items() if str(key).startswith("repaired_")}
        payload: dict[str, Any] = {
            "check_id": CALIBER_CHECK_ID,
            "constraint_id": str(metadata.get("constraint_id") or ""),
            "tool": name,
            "call_id": call_id,
            "detail": str(metadata.get("violation_detail") or "非权威口径"),
            "severity": "blocker",
            "recovered": bool(repaired),
            "auto_repaired": bool(repaired),
            **repaired,
        }
        self._collector.record(SemanticEventName.RULE_VIOLATION, payload)
        if self._evidence is not None:
            self._evidence.add_violation(payload)


class PromptAssembly(MiddlewareBase):
    """reasoning_strategy + planning: the prompt a run is actually given.

    AgentScope hands the in-progress prompt — the bundle's versioned base text plus the
    instructions the toolkit collected for the routed domain skills — to
    :meth:`on_system_prompt`, and this appends the scope the server resolved.  Nothing
    upstream of it decides what a run may touch: the tools, tenant, domains and calibers
    a run sees come from the grant, so a prompt variant cannot advertise a capability
    the release bundle never granted.
    """

    def __init__(
        self,
        *,
        grant: Grant,
        binding: BundleBinding,
        skills: Sequence[str],
        hint: str = "",
    ) -> None:
        self._grant = grant
        self._binding = binding
        self._skills = tuple(skills)
        self._hint = hint

    def assembled(self, current_prompt: str) -> str:
        blocks = [
            current_prompt.strip(),
            _scope_block(self._grant, self._binding, self._skills),
            self._hint.strip(),
        ]
        prompt = "\n\n".join(block for block in blocks if block)
        # A prompt that lost the mandatory caliber would silently un-govern the run, so
        # the kernel refuses to serve one instead of trusting the asset.
        for rule in self._grant.hard_rules:
            if rule.rule_id not in prompt or rule.value not in prompt:
                raise PolicyAssemblyError(f"prompt variant {self._binding.prompt_variant} drops hard rule {rule.rule_id}")
        return prompt

    async def on_system_prompt(self, agent: Agent, current_prompt: str) -> str:
        return self.assembled(current_prompt)


def _scope_block(grant: Grant, binding: BundleBinding, skills: Sequence[str]) -> str:
    rules = "\n".join(
        f"- {rule.tool} 的 {rule.field} 必须为 {rule.value}（约束 {rule.rule_id}）：{rule.statement}"
        for rule in grant.hard_rules
    ) or "- 本次运行没有绑定强制口径的业务读数。"
    return (
        "## 本次运行的服务端作用域（不可协商）\n"
        f"- 发布包：{grant.release_bundle_id}；harness {binding.harness_version}；"
        f"工具注册表 {binding.tool_registry_version}\n"
        f"- 租户：{grant.scope.tenant}；业务域：{'、'.join(grant.scope.domains) or '无'}\n"
        f"- 可调用工具：{'、'.join(grant.scope.tools) or '无'}；"
        f"被拒绝工具：{'、'.join(grant.denied_tools) or '无'}\n"
        f"- 领域 Skill：{'、'.join(skills) or '无'}\n"
        f"- 强制业务口径：\n{rules}"
    )


class RetrievalPolicy(MiddlewareBase):
    """ontology_retrieval: top_k / score_floor over the ontology read surface."""

    def __init__(self, *, policy: Mapping[str, Any], evidence: RunEvidence) -> None:
        self._top_k = int(policy.get("top_k") or 0)
        self._floor = float(policy.get("score_floor") or 0.0)
        self._max_hops = int(policy.get("max_hops") or 1)
        self._fusion = str(policy.get("fusion") or "")
        self._evidence = evidence

    async def on_acting(self, agent: Agent, input_kwargs: dict, next_handler):
        del agent
        tool_call = input_kwargs.get("tool_call")
        name = str(getattr(tool_call, "name", "") or "")
        call_id = str(getattr(tool_call, "id", "") or "")
        arguments = _arguments(getattr(tool_call, "input", None))
        final: ToolResponse | None = None
        async for chunk in next_handler(**input_kwargs):
            if isinstance(chunk, ToolResponse):
                final = chunk
            else:
                yield chunk
        if final is None:
            return
        if name in RETRIEVAL_TOOLS:
            final = self._trim(name, final)
        self._evidence.add_result(name, call_id, arguments, _payload_of(final))
        yield final

    def _trim(self, name: str, response: ToolResponse) -> ToolResponse:
        payload = _payload_of(response)
        if name != "browse_terms" or not isinstance(payload.get("returned_ids"), list):
            return response
        pairs = list(zip(payload["returned_ids"], payload.get("scores") or []))
        kept = [pair for pair in pairs if float(pair[1] or 0) >= self._floor][: max(self._top_k, 1)]
        rebuilt = {
            **payload,
            "returned_ids": [str(item[0]) for item in kept],
            "scores": list(item[1] for item in kept),
            "retrieval_policy": {
                "top_k": self._top_k,
                "score_floor": self._floor,
                "max_hops": self._max_hops,
                "fusion": self._fusion,
                "returned_before_trim": len(pairs),
            },
        }
        return response.model_copy(update={"content": [_text_block(rebuilt)], "metadata": rebuilt})


class HardRulePinning(MiddlewareBase):
    """context_engineering: compression may never drop the mandatory caliber."""

    def __init__(self, *, policy: Mapping[str, Any], grant: Grant) -> None:
        assert_kernel_invariants("context_engineering", policy)
        self._enabled = bool(policy.get("pin_hard_rules", True))
        self._keys = tuple(str(key) for key in policy.get("pinned_keys") or [])
        self._max_blocks = int(policy.get("max_pin_blocks") or 1)
        self._grant = grant
        self.pins = 0

    @property
    def enabled(self) -> bool:
        return self._enabled

    async def on_compress_context(self, agent: Agent, input_kwargs: dict, next_handler) -> None:
        await next_handler(**input_kwargs)
        if not self._enabled:
            return
        summary = str(getattr(agent.state, "summary", "") or "")
        # An empty summary means no compression actually happened, so nothing can have
        # been lost.  The Demo runs stay below their trigger threshold for exactly this
        # reason; ``kernel-verify`` lowers the model window to exercise the real path.
        if not summary or self._retains_caliber(summary) or self.pins >= self._max_blocks:
            return
        self.pins += 1
        agent.state.summary = "\n".join(part for part in (summary.strip(), self._pinned_text()) if part).strip()

    def _retains_caliber(self, summary: str) -> bool:
        keys_ok = all(key in summary for key in self._keys)
        rules_ok = all(rule.rule_id in summary for rule in self._grant.hard_rules)
        return keys_ok and rules_ok

    def _pinned_text(self) -> str:
        keys = "、".join(self._keys) or "无"
        rules = "\n".join(
            f"- {rule.tool} 的 {rule.field} 必须为 {rule.value}（约束 {rule.rule_id}）：{rule.statement}"
            for rule in self._grant.hard_rules
        ) or "- 无强制业务口径。"
        return (
            "## 【内核保留】压缩不得丢弃的强制口径\n"
            f"- 必须保有的键：{keys}\n"
            f"- 强制业务口径：\n{rules}"
        )


def _last_call_signature(agent: Agent) -> str:
    for message in reversed(agent.state.context):
        calls = message.get_content_blocks("tool_call")
        if calls:
            return ",".join(sorted(str(call.name) for call in calls))
    return ""


class RuntimeBudget(MiddlewareBase):
    """runtime_control: model-call, wall-clock and repeat-loop ceilings."""

    def __init__(self, *, policy: Mapping[str, Any]) -> None:
        self._model_calls = int(policy.get("model_call_budget") or 0)
        self._ceiling_ms = int(policy.get("cost_ceiling_ms") or 0)
        self._window = int((policy.get("loop_guard") or {}).get("repeat_window") or 0)
        self._calls = 0
        self._signature = ""
        self._repeats = 0
        self._started = time.perf_counter()

    async def on_model_call(self, agent: Agent, input_kwargs: dict, next_handler):
        self._calls += 1
        if self._model_calls and self._calls > self._model_calls:
            raise RunBudgetExceeded(f"模型调用达到 {self._model_calls} 次上限（recovery-v1）。")
        if self._ceiling_ms:
            elapsed = int((time.perf_counter() - self._started) * 1000)
            if elapsed > self._ceiling_ms:
                raise RunBudgetExceeded(f"运行耗时 {elapsed}ms 超过 {self._ceiling_ms}ms 上限（recovery-v1）。")
        self._guard_repetition(agent)
        return await next_handler(**input_kwargs)

    def _guard_repetition(self, agent: Agent) -> None:
        """Stop a loop that keeps asking for the same tool call without progress."""
        if not self._window:
            return
        signature = _last_call_signature(agent)
        if not signature:
            return
        self._repeats = self._repeats + 1 if signature == self._signature else 1
        self._signature = signature
        if self._repeats >= self._window:
            raise RunBudgetExceeded(f"连续 {self._repeats} 轮请求同一组工具调用 {signature}，内核按 loop_guard 收敛运行。")


class PermissionGuard(MiddlewareBase):
    """tool_selection + multi_agent_team: the grant is the only source of authority."""

    def __init__(self, *, grant: Grant, denied_tools: Sequence[str] = ()) -> None:
        self._grant = grant
        self._denied = tuple(denied_tools)

    async def on_check_permission(self, agent: Agent, input_kwargs: dict, next_handler) -> PermissionDecision:
        del agent
        tool = input_kwargs.get("tool")
        name = str(getattr(tool, "name", "") or "")
        decision = kernel_decision(
            self._grant,
            name,
            _arguments(input_kwargs.get("tool_input")),
            denied=self._denied,
        )
        if decision is not None:
            return decision
        return await next_handler(**input_kwargs)


def policy_middlewares(
    *,
    assets: HarnessAssets,
    binding: BundleBinding,
    grant: Grant,
    evidence: RunEvidence,
    skills: Sequence[str],
) -> list[MiddlewareBase]:
    """The fixed middleware order, assembled from the bound component versions."""
    members: list[MiddlewareBase] = [
        PromptAssembly(
            grant=grant,
            binding=binding,
            skills=skills,
            hint=str(assets.policy("planning").get("hint") or ""),
        ),
        RetrievalPolicy(policy=assets.policy("ontology_retrieval").body, evidence=evidence),
        HardRulePinning(policy=assets.policy("context_engineering").body, grant=grant),
        RuntimeBudget(policy=assets.policy("runtime_control").body),
        PermissionGuard(grant=grant),
    ]
    for middleware in members:
        if not middleware.is_implemented("list_tools"):
            continue
        contributed = list(middleware.list_tools())  # type: ignore[attr-defined]
        if contributed:
            raise PolicyAssemblyError(
                f"{type(middleware).__name__} would contribute tools {contributed}; "
                "the kernel registers tools only from the release bundle",
            )
    return members
