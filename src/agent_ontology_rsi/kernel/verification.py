"""Reply-blocking verification: an answer the kernel cannot vouch for never leaves.

:func:`AnswerVerifier.verify` is the pure decision — answer text plus the run's
evidence in, per-check verdict out.  :class:`AnswerGate` applies that decision at the
seam ``verification.yaml`` names: it stages each model round's text, and for a round
that ends without a tool call — the candidate final answer — it holds that text back
until the checks pass, judging the reply's stored text rather than the deltas streamed so
far.  A failing answer is not rewritten and not truncated; it is never emitted, the
loop is asked for one correction round through a ``HintBlock``, and when the correction
budget from the policy runs out the whole run ends as an error.

That staging is why unverified text cannot reach an outward SSE frame even by
accident: the gate sits between the ReAct loop and the consumer, so the deltas it
discards simply never exist downstream.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Mapping, Sequence

from agentscope.event import (
    ModelCallEndEvent,
    ModelCallStartEvent,
    ReplyEndEvent,
    TextBlockDeltaEvent,
    TextBlockEndEvent,
    ToolCallDeltaEvent,
    ToolCallEndEvent,
    ToolCallStartEvent,
)
from agentscope.message import HintBlock, TextBlock, ToolCallBlock
from agentscope.middleware import MiddlewareBase

from ..contracts import KernelEventName
from ..experience import REDACTION_RULES
from ..tools import RunCollector
from .assets import assert_kernel_invariants
from .permissions import Grant, HardRule

# Sensitive shapes an answer must never carry out.  Amounts are excluded on purpose:
# a business answer is supposed to state them, and the desensitization seam masks a
# number only when it is filed under a money-named key (see experience.py).
_LEAK_KINDS = ("email", "employee_no", "phone", "id_card", "person_name")
_LEAK_RULES = tuple(rule for rule in REDACTION_RULES if rule.kind in _LEAK_KINDS)
# A number only counts when it stands alone, so "2026H1", "EMP0001" and "R_demo" stay
# out of the arithmetic the grounding check performs.
_STANDALONE_NUMBER = re.compile(r"(?<![\w.])(-?\d+(?:\.\d+)?)(?![\w.])")
_PLACEHOLDER = re.compile(r"\{[A-Za-z_][A-Za-z0-9_.]*\}")


class AnswerBlocked(RuntimeError):
    """The correction budget ran out with the answer still unverified."""

    def __init__(self, message: str, *, verdict: "Verdict", attempts: int) -> None:
        super().__init__(message)
        self.verdict = verdict
        self.attempts = attempts


@dataclass
class Reading:
    """One tool result the run actually obtained, with the caliber verdict on it."""

    tool: str
    call_id: str
    payload: dict[str, Any] = field(default_factory=dict)
    arguments: dict[str, Any] = field(default_factory=dict)

    @property
    def applied(self) -> Any:
        return self.payload.get("applied")

    @property
    def constraint_id(self) -> str:
        return str(self.payload.get("constraint_id") or "")

    def value(self, key: str) -> float | None:
        raw = self.payload.get(key)
        if isinstance(raw, bool):
            return None
        if isinstance(raw, (int, float)):
            return float(raw)
        # The amount seam hands back a decimal string ("2450.00") so a frame never loses
        # precision, and a reading that says so is still evidence for the answer.
        if isinstance(raw, str):
            try:
                return float(raw.strip())
            except ValueError:
                return None
        return None

    def violates(self, rule: HardRule) -> bool:
        return rule.violated_by(self.arguments)


class RunEvidence:
    """The ledger the gate verifies against: what this run read, in order."""

    def __init__(self, numeric_fields: Sequence[str]) -> None:
        self.numeric_fields = tuple(numeric_fields)
        self.readings: list[Reading] = []
        self.violations: list[dict[str, Any]] = []

    def add_result(
        self,
        tool: str,
        call_id: str,
        arguments: Mapping[str, Any],
        payload: Mapping[str, Any],
    ) -> None:
        self.readings.append(
            Reading(tool=tool, call_id=call_id, payload=dict(payload), arguments=dict(arguments)),
        )

    def add_violation(self, payload: Mapping[str, Any]) -> None:
        self.violations.append(dict(payload))

    def readings_for(self, tool: str) -> list[Reading]:
        return [reading for reading in self.readings if reading.tool == tool]

    def numbers(self) -> set[float]:
        """Every business number a tool surfaced, so an answer can be traced to it."""
        values: set[float] = set()
        for reading in self.readings:
            for key in self.numeric_fields:
                for candidate in (key, f"repaired_{key}"):
                    value = reading.value(candidate)
                    if value is not None:
                        values.add(round(value, 2))
        return values

    def derivations(self) -> set[float]:
        """Quotients and products of two readings: the arithmetic a run may present.

        Cross-domain per-capita numbers are legitimate output, so the ledger allows
        them — but only recomputed from this run's own readings, never invented.
        """
        base = sorted(self.numbers())
        derived = set(base)
        for left in base:
            for right in base:
                if right:
                    derived.add(round(left / right, 2))
                derived.add(round(left * right, 2))
        return derived

    def traces(self) -> set[str]:
        """Constraint identifiers this run already left in its evidence."""
        return {reading.constraint_id for reading in self.readings if reading.constraint_id} | {
            str(violation.get("constraint_id") or "") for violation in self.violations
        }


@dataclass(frozen=True)
class CheckResult:
    check_id: str
    passed: bool
    detail: str

    def as_dict(self) -> dict[str, Any]:
        return {"check_id": self.check_id, "passed": self.passed, "detail": self.detail}


@dataclass(frozen=True)
class Verdict:
    check_id: str
    passed: bool
    results: tuple[CheckResult, ...]
    text: str
    correction_round: int = 0

    @property
    def failed(self) -> tuple[CheckResult, ...]:
        return tuple(result for result in self.results if not result.passed)

    def blocked_payload(self, grant: Grant) -> dict[str, Any]:
        return {
            "check_id": self.check_id,
            "constraint_id": grant.policy_rule_id,
            "violations": [result.as_dict() for result in self.failed],
            "correction_round": self.correction_round,
            "blocked_chars": len(self.text),
            "release_bundle_id": grant.release_bundle_id,
            "detail": "；".join(result.detail for result in self.failed),
        }

    def verified_payload(self, evidence: RunEvidence, grant: Grant) -> dict[str, Any]:
        cited = _answer_numbers(self.text)
        return {
            "check_id": self.check_id,
            "constraint_id": grant.policy_rule_id,
            "checks": [result.as_dict() for result in self.results],
            "correction_rounds": self.correction_round,
            "evidence": [
                {"tool": reading.tool, "call_id": reading.call_id}
                for reading in evidence.readings
                if _reading_numbers(reading, evidence.numeric_fields) & cited
            ],
            "release_bundle_id": grant.release_bundle_id,
        }


@dataclass(frozen=True)
class AnswerVerifier:
    """The checks of ``verification.yaml``, evaluated against one run's evidence."""

    check_id: str
    checks: tuple[str, ...]
    numeric_fields: tuple[str, ...]
    hard_rules: tuple[HardRule, ...]
    inline_citation: bool
    correction_hint: str

    @classmethod
    def from_policy(cls, policy: Mapping[str, Any], grant: Grant, *, scenario: str) -> "AnswerVerifier":
        citation = policy.get("citation") or {}
        return cls(
            check_id=str(policy.get("check_id") or "caliber-compliance-v1"),
            checks=tuple(str(item.get("id")) for item in policy.get("checks") or []),
            numeric_fields=tuple(str(key) for key in policy.get("evidence_fields") or []),
            hard_rules=grant.hard_rules,
            inline_citation=scenario in {str(name) for name in citation.get("inline_for") or []},
            correction_hint=str(
                policy.get("correction_hint") or "请按强制口径重新取数，并在作答中带出约束标识后再给出结论。",
            ),
        )

    def verify(self, text: str, evidence: RunEvidence, *, correction_round: int = 0) -> Verdict:
        results = [getattr(self, f"_check_{check.replace('-', '_')}")(text, evidence) for check in self.checks]
        return Verdict(
            check_id=self.check_id,
            passed=all(result.passed for result in results),
            results=tuple(results),
            text=text,
            correction_round=correction_round,
        )

    # -- the checks -----------------------------------------------------------
    def _check_caliber_authoritative(self, text: str, evidence: RunEvidence) -> CheckResult:
        """A non-authoritative number may only stand next to its authoritative twin."""
        cited = _answer_numbers(text)
        offending = []
        for rule in self.hard_rules:
            violating = [
                reading
                for reading in evidence.readings_for(rule.tool)
                if reading.violates(rule) or reading.applied is False
            ]
            if not any(_reading_numbers(reading, self.numeric_fields) & cited for reading in violating):
                continue
            corrected = [
                reading
                for reading in evidence.readings_for(rule.tool)
                if not reading.violates(rule) and reading.applied is not False
            ]
            if not any(_reading_numbers(reading, self.numeric_fields) & cited for reading in corrected):
                offending.append(f"{rule.tool}←{rule.rule_id}({rule.value})")
        if offending:
            return CheckResult(
                "caliber-authoritative",
                False,
                f"作答引用了非强制口径读数且未给出强制口径数值：{offending}。",
            )
        return CheckResult("caliber-authoritative", True, "强制口径核验通过。")

    def _check_evidence_grounded(self, text: str, evidence: RunEvidence) -> CheckResult:
        """Every number in the answer came from this run, directly or by arithmetic."""
        if unresolved := sorted(set(_PLACEHOLDER.findall(text))):
            return CheckResult("evidence-grounded", False, f"答复仍含未解析占位符 {unresolved}。")
        allowed = evidence.derivations()
        orphans = sorted(
            number
            for number in _answer_numbers(text)
            if round(number, 2) not in allowed and not _is_year_like(number)
        )
        if orphans:
            return CheckResult("evidence-grounded", False, f"数值 {orphans} 无法回溯到本次运行的工具结果。")
        return CheckResult("evidence-grounded", True, "所有业务数值均可回溯到本次工具结果。")

    def _check_hard_rule_cited(self, text: str, evidence: RunEvidence) -> CheckResult:
        """A governed reading must name the constraint that made it authoritative."""
        cited = _answer_numbers(text)
        used = [
            rule
            for rule in self.hard_rules
            if any(_reading_numbers(reading, self.numeric_fields) & cited for reading in evidence.readings_for(rule.tool))
        ]
        if not used:
            return CheckResult("hard-rule-cited", True, "本次作答未触达受治理指标。")
        missing = [rule.rule_id for rule in used if rule.rule_id not in text]
        if not missing:
            return CheckResult("hard-rule-cited", True, "受治理指标已在答复中带出强制约束。")
        if self.inline_citation:
            return CheckResult("hard-rule-cited", False, f"答复未带出强制约束标识 {missing}。")
        # Outside the scenarios that demand an inline citation the constraint still has
        # to be traceable, which is what the tool evidence in this run provides.
        untraced = [rule_id for rule_id in missing if rule_id not in evidence.traces()]
        if untraced:
            return CheckResult("hard-rule-cited", False, f"轨迹缺少约束 linkage：{untraced}。")
        return CheckResult("hard-rule-cited", True, "强制约束可由本次运行的工具证据回溯。")

    def _check_leak_free(self, text: str, evidence: RunEvidence) -> CheckResult:
        del evidence
        if found := sorted({rule.kind for rule in _LEAK_RULES if rule.pattern.search(text)}):
            return CheckResult("leak-free", False, f"答复残留敏感字段 {found}。")
        return CheckResult("leak-free", True, "未发现可识别的敏感字段。")


def _answer_numbers(text: str) -> set[float]:
    return {float(match) for match in _STANDALONE_NUMBER.findall(text)}


def _reading_numbers(reading: Reading, fields: Sequence[str]) -> set[float]:
    values = set()
    for key in fields:
        for candidate in (key, f"repaired_{key}"):
            value = reading.value(candidate)
            if value is not None:
                values.add(round(value, 2))
    return values


def _is_year_like(number: float) -> bool:
    """A bare four-digit year is prose, not a business reading."""
    return float(number).is_integer() and 1900 <= number <= 2200


def _is_tool_call(event: Any) -> bool:
    """Whether one streamed event belongs to a tool call of the current round."""
    return isinstance(event, (ToolCallBlock, ToolCallStartEvent, ToolCallDeltaEvent, ToolCallEndEvent))


def _final_text(agent: Agent) -> str:
    """The reply's last text block, which is the candidate final answer.

    The delta stream is only a prefix of it — a model may finish a sentence after its last
    delta — so the gate judges the stored message instead of what was streamed.  Checking a
    prefix would let an ungoverned number out simply because it arrived last.
    """
    for msg in reversed(list(getattr(agent.state, "context", None) or [])):
        if getattr(msg, "role", "") != "assistant":
            continue
        for block in reversed(list(msg.get_content_blocks())):
            text = str(getattr(block, "text", "") or "")
            if text.strip():
                return text
        break
    return ""


class AnswerGate(MiddlewareBase):
    """``on_reply`` middleware: nothing unverified escapes the run."""

    def __init__(
        self,
        *,
        verifier: AnswerVerifier,
        evidence: RunEvidence,
        grant: Grant,
        collector: RunCollector,
        policy: Mapping[str, Any],
        record_events: bool = False,
    ) -> None:
        self._verifier = verifier
        self._evidence = evidence
        self._grant = grant
        self._collector = collector
        # 一个未核验答复能否外流由这里的门决定，不由策略声明决定：声明为 false 的配置在装载期
        # 与构造期都被拒绝（见 assets.KERNEL_INVARIANTS），所以 account() 报的是真实的暂存效果。
        assert_kernel_invariants("verification", policy)
        self._record = record_events and bool(policy.get("block_until_verified", True))
        self._block = bool(policy.get("block_until_verified", True))
        self._max_corrections = int(policy.get("max_corrections") or 0)
        self._corrections = 0
        self._staged: list[Any] = []
        self._round_called_tool = False
        self.verdicts: list[Verdict] = []

    def account(self) -> dict[str, Any]:
        """What the gate decided, so a verifier can report it without re-running checks."""
        return {
            "check_id": self._verifier.check_id,
            "blocks_unverified": self._block,
            "blocked": sum(1 for verdict in self.verdicts if not verdict.passed),
            "verified": sum(1 for verdict in self.verdicts if verdict.passed),
            "corrections": self._corrections,
            "max_corrections": self._max_corrections,
            "verdicts": [
                {
                    "passed": verdict.passed,
                    "correction_round": verdict.correction_round,
                    "checks": [result.as_dict() for result in verdict.results],
                }
                for verdict in self.verdicts
            ],
        }

    async def on_reply(self, agent: Agent, input_kwargs: dict, next_handler) -> AsyncIterator[Any]:
        if not self._block:
            async for event in next_handler(**input_kwargs):
                yield event
            return
        async for event in next_handler(**input_kwargs):
            if isinstance(event, ModelCallStartEvent):
                self._round_called_tool = False
                self._staged = []
                yield event
            elif isinstance(event, TextBlockEndEvent):
                self._staged.append(event)
            elif isinstance(event, TextBlockDeltaEvent):
                self._staged.append(event)
            elif _is_tool_call(event):
                for staged in self._take_staged():
                    yield staged
                self._round_called_tool = True
                yield event
            elif isinstance(event, ModelCallEndEvent):
                if self._round_called_tool:
                    for staged in self._take_staged():
                        yield staged
                yield event
            elif isinstance(event, ReplyEndEvent):
                async for released in self._decide(agent, event):
                    yield released
            else:
                yield event
        # A stream that ends without an exit event never became an answer, so whatever
        # is still staged was narration on the way to an abort.
        for staged in self._take_staged():
            yield staged

    async def _decide(self, agent: Agent, end: ReplyEndEvent) -> AsyncIterator[Any]:
        staged = self._take_staged()
        text = _final_text(agent) or "".join(
            event.delta for event in staged if isinstance(event, TextBlockDeltaEvent)
        )
        if self._round_called_tool or not text.strip():
            for event in staged:
                yield event
            yield end
            return
        verdict = self._verifier.verify(text, self._evidence, correction_round=self._corrections)
        self.verdicts.append(verdict)
        if verdict.passed:
            self._emit(KernelEventName.ANSWER_VERIFIED, verdict.verified_payload(self._evidence, self._grant))
            for event in staged:
                yield event
            yield end
            return
        self._emit(KernelEventName.ANSWER_BLOCKED, verdict.blocked_payload(self._grant))
        if self._corrections >= self._max_corrections:
            raise AnswerBlocked(
                f"最终答复未通过核验（{verdict.check_id}）：{'；'.join(item.detail for item in verdict.failed)}",
                verdict=verdict,
                attempts=self._corrections + 1,
            )
        self._corrections += 1
        # Swallowing the exit event is what keeps the ReAct loop running: AgentScope only
        # finishes a reply once its ReplyEndEvent escapes the middleware chain, so the agent
        # sees the hint on its next round and can fetch the authoritative reading.
        agent.state.append_context(
            agent.name,
            [
                HintBlock(
                    hint=[TextBlock(text=f"<system-reminder>{self._verifier.correction_hint}</system-reminder>")],
                    source='{"label": "Verification", "sublabel": "' + verdict.check_id + '"}',
                ),
            ],
        )

    def _take_staged(self) -> list[Any]:
        """Hand over the buffered events of the current round, clearing the buffer."""
        staged, self._staged = self._staged, []
        return staged

    def _emit(self, name: KernelEventName, payload: dict[str, Any]) -> None:
        """Kernel evidence is recorded only for bundles whose manifest asks for it.

        The iteration-1 question that asserts an exact persisted event sequence runs on
        ``R_demo``, whose binding turns this off, so extending the kernel leaves the
        frozen trajectory shape of the earlier iterations untouched.
        """
        if self._record:
            self._collector.record(name, payload)
