"""Versioned Demo scenario scripts: the deterministic plan the model follows."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Iterator

SUPPORTED_SCRIPT_VERSIONS = frozenset({"script-v1"})
DEFAULT_ERROR_TYPE = "upstream_timeout"
# Tools whose scripted arguments carry plan nodes, mapped to the argument holding them.
PLAN_ARGUMENTS = {"create_plan": "tasks", "revise_plan": "add_tasks"}


class StepKind(StrEnum):
    TOOL = "tool"
    ANSWER = "answer"
    FAIL = "fail"


class ScriptError(ValueError):
    """Raised when a seeded scenario script is not executable."""


@dataclass(frozen=True)
class TransientFailure:
    """How often one scripted call is made to fail, and with which error class.

    ``retry_with`` is the argument overlay the retry policy applies before it
    calls the tool again; an empty overlay means the policy retries unchanged.
    """

    attempts: int
    error_type: str = DEFAULT_ERROR_TYPE
    retry_with: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class ScriptStep:
    kind: StepKind
    step_id: str
    tool: str = ""
    call_id: str = ""
    alias: str = ""
    tool_input: dict[str, Any] = field(default_factory=dict)
    narration: str = ""
    text: str = ""
    transient: TransientFailure | None = None


@dataclass(frozen=True)
class DemoScript:
    script_version: str
    scenario: str
    steps: tuple[ScriptStep, ...]

    @classmethod
    def parse(cls, payload: dict[str, Any], *, scenario: str) -> "DemoScript":
        version = str(payload.get("script_version", ""))
        if version not in SUPPORTED_SCRIPT_VERSIONS:
            raise ScriptError(f"unsupported script_version {version!r}")
        raw_steps = payload.get("steps")
        if not isinstance(raw_steps, list) or not raw_steps:
            raise ScriptError("script needs a non-empty steps list")

        steps: list[ScriptStep] = []
        seen: set[str] = set()
        plan_ids: set[str] = set()
        for index, item in enumerate(raw_steps):
            if not isinstance(item, dict):
                raise ScriptError(f"step {index} is not an object")
            try:
                kind = StepKind(str(item.get("type")))
            except ValueError:
                raise ScriptError(f"step {index} has unknown type") from None
            step_id = str(item.get("id") or f"step-{index}")
            if step_id in seen:
                raise ScriptError(f"duplicate step id {step_id!r}")
            seen.add(step_id)
            step = _build_step(kind, step_id, index, item, seen)
            if step.kind is StepKind.TOOL:
                _validate_plan(step, plan_ids)
            steps.append(step)

        return cls(script_version=version, scenario=scenario, steps=tuple(steps))

    def __iter__(self) -> Iterator[ScriptStep]:
        return iter(self.steps)

    def after(self, step: ScriptStep) -> Iterator[ScriptStep]:
        """Yield the steps that follow the given one."""
        found = False
        for candidate in self.steps:
            if found:
                yield candidate
            found = found or candidate.step_id == step.step_id

    def event_hint(self) -> list[str]:
        return [step.tool for step in self.steps if step.kind is StepKind.TOOL]


def _build_step(
    kind: StepKind,
    step_id: str,
    index: int,
    item: dict[str, Any],
    seen: set[str],
) -> ScriptStep:
    if kind is StepKind.TOOL:
        tool = str(item.get("name") or "")
        if not tool:
            raise ScriptError(f"step {index} of type tool needs a name")
        call_id = str(item.get("call_id") or "")
        if not call_id:
            raise ScriptError(f"step {index} of type tool needs a call_id")
        if call_id in seen:
            raise ScriptError(f"duplicate call_id {call_id!r}")
        seen.add(call_id)
        tool_input = item.get("input")
        if not isinstance(tool_input, dict):
            raise ScriptError(f"tool step {step_id} needs an input object")
        return ScriptStep(
            kind=kind,
            step_id=step_id,
            tool=tool,
            call_id=call_id,
            alias=str(item.get("alias") or tool),
            tool_input=tool_input,
            narration=str(item.get("narration") or ""),
            transient=_transient(item, step_id, tool_input),
        )
    text = str(item.get("text") or item.get("message") or "")
    if not text:
        raise ScriptError(f"step {index} of type {kind.value} needs text")
    return ScriptStep(kind=kind, step_id=step_id, text=text)


def _transient(item: dict[str, Any], step_id: str, tool_input: dict[str, Any]) -> TransientFailure | None:
    """Read the scripted fault injection, if the step asks for one."""
    attempts = int(item.get("transient_failures") or 0)
    if attempts <= 0:
        return None
    overlay = item.get("retry_with") or {}
    if not isinstance(overlay, dict):
        raise ScriptError(f"{step_id} retry_with must be an object")
    unknown = sorted(set(overlay) - set(tool_input))
    if unknown:
        raise ScriptError(f"{step_id} retry_with changes unknown arguments {unknown}")
    return TransientFailure(
        attempts=attempts,
        error_type=str(item.get("transient_error_type") or DEFAULT_ERROR_TYPE),
        retry_with=overlay,
    )


def _validate_plan(step: ScriptStep, declared: set[str]) -> None:
    """Check the scripted plan nodes form a DAG the tools can materialize.

    A node may only depend on ids declared before it — earlier in the same step
    or in a previous plan step — which makes a cycle impossible to seed.
    """
    argument = PLAN_ARGUMENTS.get(step.tool)
    if argument is None:
        return
    items = step.tool_input.get(argument)
    if not isinstance(items, list) or not items:
        raise ScriptError(f"{step.step_id} needs a non-empty {argument} list")
    for item in items:
        if not isinstance(item, dict):
            raise ScriptError(f"{step.step_id} {argument} entry is not an object")
        task_id = str(item.get("id") or "")
        if not task_id:
            raise ScriptError(f"{step.step_id} {argument} entry needs an id")
        if task_id in declared:
            raise ScriptError(f"duplicate plan node id {task_id!r}")
        dependencies = item.get("depends_on") or []
        if not isinstance(dependencies, list):
            raise ScriptError(f"plan node {task_id} needs a depends_on list")
        for dependency in dependencies:
            if dependency not in declared:
                raise ScriptError(
                    f"plan node {task_id} depends on undeclared node {dependency!r}",
                )
        declared.add(task_id)
