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
import time
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any, AsyncIterator

from agentscope.event import TextBlockDeltaEvent
from agentscope.message import Msg, UserMsg

from .contracts import RunFrame, TrajectoryRecord
from .demo_model import DemoModelFailure
from .identity import Identity
from .kernel.assembly import AGENT_NAME, MODEL_MODE, GovernedRun, build_governed_run
from .kernel.assets import HarnessAssets
from .kernel.middlewares import CALIBER_CHECK_ID
from .runtime import DEMO_VERSION, HARNESS_SEED_VERSION, Settings, load_versioned_document
from .script import DemoScript, ScriptError
from .store import QuestionRow, RuntimeData
from .telemetry import Observability, new_trace_id
from .tools import RunCollector

__all__ = [
    "AGENT_NAME",
    "CALIBER_CHECK_ID",
    "MODEL_MODE",
    "RunHarness",
    "RunOutcome",
    "UnknownQuestion",
    "load_harness_assets",
]

# 迭代 5 起提示词、口径与权限都来自版本化资产（``kernel/assembly.py``）。这两个名称仍然
# 从这里导出：评测回放面与工作台风扇共用同一个 §5.1 校验标识，它属于冻结契约。


class UnknownQuestion(LookupError):
    """The requested Demo question id is not in the seeded version."""

    def __init__(self, question_id: str) -> None:
        super().__init__(f"unknown question {question_id!r}")
        self.question_id = question_id


@lru_cache(maxsize=4)
def _assets(assets_dir: str, seed_file: str) -> HarnessAssets:
    seed = load_versioned_document(Path(seed_file), "harness_seed_version", HARNESS_SEED_VERSION)
    return HarnessAssets.load(assets_dir, seed=seed)


def load_harness_assets(settings: Settings) -> HarnessAssets:
    """The versioned asset set one process executes against, read once."""
    return _assets(str(settings.harness_assets_dir), str(settings.harness_seed_file))


@dataclass
class RunOutcome:
    """What one agent execution produced, separate from persistence."""

    answer: str = ""
    error: str | None = None
    duration_ms: int = 0
    verification: dict[str, Any] | None = None


@dataclass
class RunHarness:
    """Drives a versioned script through AgentScope against one data seam."""

    settings: Settings
    store: RuntimeData
    observability: Observability
    assets: HarnessAssets | None = None

    async def stream(
        self,
        question_id: str,
        *,
        identity: Identity | None = None,
        outcome: RunOutcome | None = None,
    ) -> AsyncIterator[RunFrame]:
        row = self.store.question(question_id)
        if row is None:
            raise UnknownQuestion(question_id)

        trace_id = new_trace_id()
        envelope = row.envelope_fields(trace_id)
        yield RunFrame(name="started", data={"envelope": envelope})

        collector = RunCollector()
        queue: asyncio.Queue[RunFrame | None] = asyncio.Queue()
        outcome = outcome or RunOutcome()
        worker = asyncio.create_task(
            self._execute(row, trace_id, envelope, collector, queue, outcome, identity),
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
        identity: Identity | None,
    ) -> None:
        started = time.perf_counter()
        run: GovernedRun | None = None
        try:
            with self.observability.run_span(trace_id, envelope):
                script = DemoScript.parse(row.script, scenario=row.scenario)
                run = self._build_run(row, script, collector, envelope, identity)
                async for event in run.agent.reply_stream(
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
            if run is not None:
                outcome.verification = run.account()
            self._drain(collector, queue)
            outcome.duration_ms = int((time.perf_counter() - started) * 1000)
            queue.put_nowait(None)

    def _build_run(
        self,
        row: QuestionRow,
        script: DemoScript,
        collector: RunCollector,
        envelope: dict[str, Any],
        identity: Identity | None,
    ) -> GovernedRun:
        """Assemble the governed agent: the kernel owns scope, tools, prompt and gate."""
        return build_governed_run(
            settings=self.settings,
            assets=self.assets or load_harness_assets(self.settings),
            store=self.store,
            row=row,
            script=script,
            collector=collector,
            envelope=envelope,
            identity=identity,
        )

    @staticmethod
    def _drain(collector: RunCollector, queue: asyncio.Queue[RunFrame | None]) -> None:
        for name, payload in collector.drain():
            queue.put_nowait(
                RunFrame(name="semantic_event", data={"name": name, "payload": payload}),
            )

    async def collect(self, question_id: str, *, identity: Identity | None = None) -> dict[str, Any]:
        """Run to completion and return the whole frame sequence (self-check path)."""
        outcome = RunOutcome()
        frames = [frame async for frame in self.stream(question_id, identity=identity, outcome=outcome)]
        return {
            "frames": [frame.model_dump() for frame in frames],
            "terminal": frames[-1].name if frames else None,
            "trace_id": frames[-1].data.get("trace_id") if frames else None,
            "answer": outcome.answer,
            "verification": outcome.verification,
        }
