"""The run harness: one interface that turns a question into a streamed run.

``RunHarness.stream`` is the whole online contract.  A caller only has to know
the frame order it guarantees:

1. exactly one ``started`` frame carrying the serialized ``TraceEnvelope``;
2. any number of ``text_delta`` and ``semantic_event`` frames, interleaved in
   the order the AgentScope loop produced them;
3. exactly one terminal frame — ``done`` only when the trajectory was persisted,
   otherwise ``run_error``.

Everything else stays behind the interface: building the scripted model and the
toolkit, driving ``Agent.reply_stream`` through ``MiddlewareBase`` hooks, binding
the OpenTelemetry run span so the trajectory ``trace_id`` and the OTel trace id
are the same value, collecting semantic events from the run collector, and
handing the document to the store for validation, partitioned persistence or
isolation.

The agent runs in a producer task so the OTel context is attached and detached
inside one task, while the HTTP consumer keeps yielding frames as they arrive.
"""

from __future__ import annotations

import asyncio
import json
import time
from dataclasses import dataclass
from typing import Any, AsyncIterator

from agentscope.agent import Agent
from agentscope.event import TextBlockDeltaEvent
from agentscope.message import Msg, ToolCallBlock, UserMsg
from agentscope.middleware import MiddlewareBase, TracingMiddleware
from agentscope.tool import ToolResponse, Toolkit

from .contracts import RunFrame, SemanticEventName, TrajectoryRecord
from .demo_model import DemoModelFailure, ScriptedChatModel
from .runtime import DEMO_VERSION, Settings
from .script import DemoScript, ScriptError
from .store import QuestionRow, RuntimeData
from .telemetry import Observability, new_trace_id
from .tools import DemoTools, RunCollector

MODEL_MODE = "scripted-demo"
AGENT_NAME = "ontology-rsi-demo"
# The §5.1 check identifier for the caliber guard; it moves with harness_version.
CALIBER_CHECK_ID = "caliber-compliance-v1"

SYSTEM_PROMPT = """你是经营本体复盘助手（Demo）。
严格按会话中给出的问题推进：先用 browse_terms 浏览术语，再用 resolve_semantics 取回权威映射与约束，
然后只使用强制口径调用 query_contract_metric 取数，并使用 create_plan、revise_plan、spawn_member
记录计划、修订与复核组队。所有结论必须来自工具返回的数值，不要臆测。"""


class UnknownQuestion(LookupError):
    """The requested Demo question id is not in the seeded version."""

    def __init__(self, question_id: str) -> None:
        super().__init__(f"unknown question {question_id!r}")
        self.question_id = question_id


class RuleComplianceMiddleware(MiddlewareBase):
    """Emit ``evaluation.rule_violation`` from the real tool result."""

    def __init__(self, collector: RunCollector) -> None:
        self._collector = collector

    async def on_acting(self, agent: Agent, input_kwargs: dict, next_handler):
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
        metadata = response.metadata or _result_text(response)
        if metadata.get("applied") is not False:
            return
        name = tool_call.name if isinstance(tool_call, ToolCallBlock) else str(tool_call or "")
        call_id = tool_call.id if isinstance(tool_call, ToolCallBlock) else ""
        repaired = metadata.get("repaired_amount_wan")
        payload: dict[str, Any] = {
            "check_id": CALIBER_CHECK_ID,
            "constraint_id": str(metadata.get("constraint_id") or ""),
            "tool": name,
            "call_id": call_id,
            "detail": str(metadata.get("violation_detail") or "非权威口径"),
            "severity": "blocker",
            "recovered": repaired is not None,
            "auto_repaired": repaired is not None,
        }
        if repaired is not None:
            payload["repaired_amount_wan"] = repaired
            payload["repaired_contract_count"] = metadata.get("repaired_contract_count")
        self._collector.record(SemanticEventName.RULE_VIOLATION, payload)


def _result_text(response: ToolResponse) -> dict[str, Any]:
    """Fallback to the tool result body when metadata did not survive."""
    for block in response.content:
        text = getattr(block, "text", "")
        try:
            parsed = json.loads(text)
        except ValueError:
            continue
        if isinstance(parsed, dict):
            return parsed
    return {}


@dataclass
class RunOutcome:
    """What one agent execution produced, separate from persistence."""

    answer: str = ""
    error: str | None = None
    duration_ms: int = 0


@dataclass
class RunHarness:
    """Drives a versioned script through AgentScope against one data seam."""

    settings: Settings
    store: RuntimeData
    observability: Observability

    async def stream(self, question_id: str) -> AsyncIterator[RunFrame]:
        row = self.store.question(question_id)
        if row is None:
            raise UnknownQuestion(question_id)

        trace_id = new_trace_id()
        envelope = row.envelope_fields(trace_id)
        yield RunFrame(name="started", data={"envelope": envelope})

        collector = RunCollector()
        queue: asyncio.Queue[RunFrame | None] = asyncio.Queue()
        outcome = RunOutcome()
        worker = asyncio.create_task(
            self._execute(row, trace_id, envelope, collector, queue, outcome),
        )
        try:
            while (frame := await queue.get()) is not None:
                yield frame
        finally:
            await worker

        record = TrajectoryRecord(
            document={"envelope": envelope, "events": collector.events_payload()},
            question_id=row.id,
            prompt=row.prompt,
            answer=outcome.answer,
            status="failed" if outcome.error else "succeeded",
            model_mode=MODEL_MODE,
            demo_version=row.demo_version or DEMO_VERSION,
            duration_ms=outcome.duration_ms,
        )
        result = self.store.ingest(record)
        self.observability.flush()
        if outcome.error:
            yield RunFrame(name="run_error", data={"message": outcome.error, "trace_id": trace_id})
        elif not result.stored:
            yield RunFrame(
                name="run_error",
                data={
                    "message": f"轨迹缺少版本锚点，已进入隔离队列：{result.reason}",
                    "trace_id": trace_id,
                },
            )
        else:
            yield RunFrame(name="done", data={"trace_id": result.trace_id or trace_id})

    async def _execute(
        self,
        row: QuestionRow,
        trace_id: str,
        envelope: dict[str, Any],
        collector: RunCollector,
        queue: asyncio.Queue[RunFrame | None],
        outcome: RunOutcome,
    ) -> None:
        started = time.perf_counter()
        try:
            with self.observability.run_span(trace_id, envelope):
                script = DemoScript.parse(row.script, scenario=row.scenario)
                agent = self._build_agent(script, collector, envelope)
                async for event in agent.reply_stream(
                    UserMsg("user", row.prompt),
                    yield_final_msg=True,
                ):
                    if isinstance(event, Msg):
                        outcome.answer = event.get_text_content() or outcome.answer
                        continue
                    if isinstance(event, TextBlockDeltaEvent) and event.delta:
                        queue.put_nowait(RunFrame(name="text_delta", data={"text": event.delta}))
                    self._drain(collector, queue)
        except (DemoModelFailure, ScriptError) as error:
            outcome.error = str(error)
        except Exception as error:  # a broken run must still reach the stream
            outcome.error = f"{type(error).__name__}: {error}"
        finally:
            self._drain(collector, queue)
            outcome.duration_ms = int((time.perf_counter() - started) * 1000)
            queue.put_nowait(None)

    def _build_agent(
        self,
        script: DemoScript,
        collector: RunCollector,
        envelope: dict[str, Any],
    ) -> Agent:
        tools = DemoTools(data=self.store, collector=collector, script=script)
        toolkit = Toolkit(tools=tools.build())
        return Agent(
            name=AGENT_NAME,
            system_prompt=SYSTEM_PROMPT,
            model=ScriptedChatModel(
                script,
                pacing_ms=self.settings.frame_pacing_ms,
                meta={key.removeprefix("enterprise."): value for key, value in envelope.items()},
            ),
            toolkit=toolkit,
            middlewares=[TracingMiddleware(), RuleComplianceMiddleware(collector)],
        )

    @staticmethod
    def _drain(collector: RunCollector, queue: asyncio.Queue[RunFrame | None]) -> None:
        for name, payload in collector.drain():
            queue.put_nowait(
                RunFrame(name="semantic_event", data={"name": name, "payload": payload}),
            )

    async def collect(self, question_id: str) -> dict[str, Any]:
        """Run to completion and return the whole frame sequence (self-check path)."""
        frames = [frame async for frame in self.stream(question_id)]
        return {
            "frames": [frame.model_dump() for frame in frames],
            "terminal": frames[-1].name if frames else None,
            "trace_id": frames[-1].data.get("trace_id") if frames else None,
        }
