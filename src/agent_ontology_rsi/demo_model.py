"""The deterministic Demo chat model adapter used when no external model is set.

The adapter implements AgentScope's :class:`ChatModelBase` interface, so the same
``Agent`` / ``reply_stream`` / ``MiddlewareBase`` flow runs whether the scripted
Demo model or a provider model is configured.  Everything it emits is derived
from the versioned scenario script and the tool results already present in the
conversation, which keeps runs reproducible across containers.
"""

from __future__ import annotations

import asyncio
import json
import math
import re
from typing import Any, AsyncGenerator, Iterable

from agentscope.credential import CredentialBase
from agentscope.formatter import OpenAIChatFormatter
from agentscope.message import Msg, TextBlock, ToolCallBlock, ToolResultBlock
from agentscope.model import ChatModelBase, ChatResponse, ChatUsage

from .script import DemoScript, ScriptStep, StepKind

PLACEHOLDER = re.compile(
    r"\{([A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)?)\}",
)
# ``{__derived:a / b}`` renders an arithmetic reading of two tool results.  It exists so a
# cross-domain answer (per-capita) quotes a number the kernel can recompute from this run's
# own evidence instead of one the script invented.
DERIVED = re.compile(r"\{__derived:\s*([^{}]+?)\s*\}")
DERIVED_OPERATORS = {
    "/": lambda left, right: left / right,
    "*": lambda left, right: left * right,
    "-": lambda left, right: left - right,
    "+": lambda left, right: left + right,
}
DEMO_TOKEN_DIVISOR = 2
DEMO_CHUNK_SIZE = 14


class DemoModelFailure(RuntimeError):
    """A scripted failure the Demo scenario asks the model to raise."""

    def __init__(self, message: str, step_id: str) -> None:
        super().__init__(message)
        self.step_id = step_id


class DemoCredential(CredentialBase):
    """Placeholder credential: the scripted Demo model needs no provider secret."""

    @classmethod
    def get_chat_model_class(cls) -> type[ChatModelBase]:
        return ScriptedChatModel


def estimate_tokens(text: str) -> int:
    """Deterministic simulated token count for the Demo model."""
    return max(1, math.ceil(len(text) / DEMO_TOKEN_DIVISOR))


class ScriptedChatModel(ChatModelBase):
    """A chat model whose behaviour is fully described by a Demo script."""

    def __init__(
        self,
        script: DemoScript,
        *,
        pacing_ms: int = 0,
        meta: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(
            credential=DemoCredential(),
            model=f"demo-scripted:{script.script_version}",
            parameters=ChatModelBase.Parameters(),
            stream=True,
            max_retries=0,
        )
        self.script = script
        self.pacing_ms = pacing_ms
        self.meta = dict(meta or {})
        self.formatter = OpenAIChatFormatter()
        self.rounds = 0
        # Answer steps the model has already voiced.  A reply the kernel's gate held back
        # stays in the conversation, so without this the loop would re-emit the very answer
        # that was refused instead of moving on to the corrected reading the script has next.
        self._spoken: set[str] = set()

    async def _call_api(
        self,
        model_name: str,
        messages: list[Msg],
        tools: list[dict] | None = None,
        tool_choice: Any = None,
        **kwargs: Any,
    ) -> ChatResponse | AsyncGenerator[ChatResponse, None]:
        self.rounds += 1
        step = self._next_step(_answered_call_ids(messages))
        if step is None:
            step = ScriptStep(
                kind=StepKind.ANSWER,
                step_id="fallback",
                text="Demo 脚本没有更多步骤，已返回当前结论。",
            )
        if step.kind is StepKind.FAIL:
            raise DemoModelFailure(step.text, step.step_id)
        if step.kind is StepKind.TOOL:
            return self._tool_round(step)
        return self._answer_round(step, messages)

    def _next_step(self, answered: set[str]) -> ScriptStep | None:
        """Pick the first step the conversation has not consumed yet."""
        for step in self.script.steps:
            if step.kind is StepKind.TOOL:
                if step.call_id not in answered:
                    return step
                continue
            if step.step_id not in self._spoken:
                return step
        return None

    async def _tool_round(self, first: ScriptStep) -> AsyncGenerator[ChatResponse, None]:
        steps = [first]
        for step in self.script.after(first):
            if step.kind is not StepKind.TOOL:
                break
            steps.append(step)

        narration = next((step.narration for step in steps if step.narration), "")
        text_id = f"narration-{first.call_id}"
        if narration:
            for piece in _chunks(narration):
                await self._pause()
                yield ChatResponse(
                    content=[TextBlock(id=text_id, text=piece)],
                    is_last=False,
                )

        calls = [
            ToolCallBlock(
                id=step.call_id,
                name=step.tool,
                input=json.dumps(step.tool_input, ensure_ascii=False, sort_keys=True),
            )
            for step in steps
        ]
        for call in calls:
            yield ChatResponse(content=[call], is_last=False)
            await self._pause()

        blocks: list[Any] = list(calls)
        if narration:
            blocks.insert(0, TextBlock(id=text_id, text=narration))
        yield ChatResponse(
            content=blocks,
            is_last=True,
            usage=self._usage(narration + "".join(step.tool for step in steps)),
        )

    async def _answer_round(
        self,
        step: ScriptStep,
        messages: list[Msg],
    ) -> AsyncGenerator[ChatResponse, None]:
        text = self.render(step.text, messages)
        self._spoken.add(step.step_id)
        block_id = f"answer-{step.step_id}"
        for piece in _chunks(text)[:-1] or []:
            await self._pause()
            yield ChatResponse(
                content=[TextBlock(id=block_id, text=piece)],
                is_last=False,
            )
        yield ChatResponse(
            content=[TextBlock(id=block_id, text=text)],
            is_last=True,
            usage=self._usage(text),
        )

    def render(self, template: str, messages: list[Msg]) -> str:
        """Fill ``{alias.field}`` and ``{__derived:a / b}`` from real tool results."""
        values = self.resolve(messages)

        def lookup(path: str) -> Any:
            cursor: Any = values
            for part in path.split("."):
                if not isinstance(cursor, dict) or part not in cursor:
                    return None
                cursor = cursor[part]
            return cursor

        def replace(match: re.Match[str]) -> str:
            found = lookup(match.group(1))
            return match.group(0) if found is None else str(found)

        def derive(match: re.Match[str]) -> str:
            parts = match.group(1).split()
            if len(parts) != 3 or parts[1] not in DERIVED_OPERATORS:
                return match.group(0)
            left = _number(lookup(parts[0]))
            right = _number(lookup(parts[2]))
            if left is None or right is None:
                return match.group(0)
            try:
                return f"{DERIVED_OPERATORS[parts[1]](left, right):.2f}"
            except ZeroDivisionError:
                return match.group(0)

        return DERIVED.sub(derive, PLACEHOLDER.sub(replace, template))

    def resolve(self, messages: list[Msg]) -> dict[str, Any]:
        """Expose tool results by alias, by tool name and as bare fields."""
        results = _tool_results(messages)
        values: dict[str, Any] = {"meta": self.meta}
        for step in self.script.steps:
            payload = results.get(step.call_id)
            if payload is None:
                continue
            values[step.alias] = payload
            values[step.call_id] = payload
            # A tool called repeatedly resolves to its most recent result.
            values[step.tool] = payload
            for key, value in payload.items():
                values.setdefault(key, value)
        return values

    def _usage(self, text: str) -> ChatUsage:
        return ChatUsage(
            input_tokens=estimate_tokens(self.script.scenario),
            output_tokens=estimate_tokens(text),
            time=0.0,
            metadata={"simulated": True, "model": self.model},
        )

    async def _pause(self) -> None:
        if self.pacing_ms:
            await asyncio.sleep(self.pacing_ms / 1000)


def _number(value: Any) -> float | None:
    """Coerce a tool field to a number: amounts arrive as decimal strings."""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value.strip())
        except ValueError:
            return None
    return None


def _answered_call_ids(messages: Iterable[Msg]) -> set[str]:
    answered: set[str] = set()
    for message in messages:
        for block in message.get_content_blocks():
            if isinstance(block, ToolResultBlock):
                answered.add(block.id)
    return answered


def _tool_results(messages: Iterable[Msg]) -> dict[str, dict[str, Any]]:
    results: dict[str, dict[str, Any]] = {}
    for message in messages:
        for block in message.get_content_blocks():
            if not isinstance(block, ToolResultBlock):
                continue
            payload = _parse_tool_output(block.output)
            if payload is not None:
                results[block.id] = payload
    return results


def _parse_tool_output(output: Any) -> dict[str, Any] | None:
    if isinstance(output, dict):
        return output
    if isinstance(output, str):
        candidates: list[str] = [output]
    elif isinstance(output, list):
        candidates = [block.text for block in output if isinstance(block, TextBlock) and block.text]
    else:
        return None
    for candidate in candidates:
        if not candidate.lstrip().startswith("{"):
            continue
        try:
            parsed = json.loads(candidate)
        except ValueError:
            continue
        if isinstance(parsed, dict):
            return parsed
    return None


def _chunks(text: str, size: int = DEMO_CHUNK_SIZE) -> list[str]:
    if not text:
        return []
    return [text[index : index + size] for index in range(0, len(text), size)]
