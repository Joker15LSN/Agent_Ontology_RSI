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
from dataclasses import dataclass, replace
from functools import lru_cache
from pathlib import Path
from typing import Any, AsyncIterator

from agentscope.event import TextBlockDeltaEvent
from agentscope.message import Msg, UserMsg

from .contracts import RunFrame, TrajectoryRecord
from .demo_model import DemoModelFailure
from .experience_center.grants import shipped_scopes
from .identity import Identity
from .kernel.assembly import (
    AGENT_NAME,
    MODEL_MODE,
    DEFAULT_RUN_IDENTITY,
    NO_AUTHORITY_ANCHOR,
    GovernedRun,
    RunAuthority,
    build_governed_run,
    resolve_authority,
)
from .kernel.assets import HarnessAssets, PolicyAssemblyError
from .kernel.middlewares import CALIBER_CHECK_ID
from .runtime import (
    DEMO_VERSION,
    HARNESS_SEED_VERSION,
    Settings,
    load_versioned_document,
)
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
    "load_release_assets",
    "run_provenance",
    "trace_visibility",
]

# 迭代 5 起提示词、口径与权限都来自版本化资产（``kernel/assembly.py``）。这两个名称仍然
# 从这里导出：评测回放面与工作台风扇共用同一个 §5.1 校验标识，它属于冻结契约。


class UnknownQuestion(LookupError):
    """The requested Demo question id is not in the seeded version."""

    def __init__(self, question_id: str) -> None:
        super().__init__(f"unknown question {question_id!r}")
        self.question_id = question_id


@lru_cache(maxsize=4)
def _assets(assets_dir: str, seed_file: str, expected_version: str) -> HarnessAssets:
    seed = load_versioned_document(Path(seed_file), "harness_seed_version", HARNESS_SEED_VERSION)
    return HarnessAssets.load(assets_dir, seed=seed, expected_version=expected_version)


def load_harness_assets(settings: Settings) -> HarnessAssets:
    """The versioned asset set one process executes against, read once."""
    return _assets(str(settings.harness_assets_dir), str(settings.harness_seed_file), "harness-assets-v1")


def load_release_assets(settings: Settings, release: dict[str, Any] | None) -> HarnessAssets:
    """The asset tree one *routed* run executes against, resolved at run start.

    §5.5 的版本粘滞从这里成立：调用方只在启动时解析一次发布包资产树，运行中权重再怎么
    改都不会重新走这里；声明的资产版本与目录来自版本中心的注册行，装载失败即整次运行
    以装配错误收口，绝不静默回退到基线树。
    """
    if not release:
        return load_harness_assets(settings)
    from .runtime import PROJECT_ROOT

    declared = Path(release["assets_dir"])
    if declared.is_absolute():
        base = declared
    else:
        # 镜像里包安装在 site-packages，PROJECT_ROOT 解析不到仓库相对路径时退回
        # 容器工作目录（Compose 各服务 WORKDIR /app，资产随镜像分层拷贝）。
        base = PROJECT_ROOT / declared
        if not (base / "manifest.json").exists():
            base = Path.cwd() / declared
    return _assets(str(base), str(settings.harness_seed_file), str(release["assets_version"]))


def trace_visibility(settings: Settings, question_id: str) -> str:
    """The scope a question declares: a floor for its runs, never a ceiling.

    The boundary a run is actually stamped with — and the one later reads honour — comes from
    :meth:`~agent_ontology_rsi.experience_center.grants.ExperienceScopes.boundary`, which also
    tightens it by the restricted business domains the run really held.
    """
    return shipped_scopes(settings).declared(question_id)


def run_provenance(
    settings: Settings,
    assets: HarnessAssets,
    row: QuestionRow,
    caller: Identity,
    authority: RunAuthority | None,
) -> dict[str, Any]:
    """Who a stored trajectory belongs to, decided from the server-verified identity.

    The funnel and ``GET /api/traces/{id}`` both read these columns instead of a question-level
    constant, so a run refused in another tenant can no longer be published as this tenant's
    public experience.  The role row comes from the same versioned ``role_scopes`` the kernel
    narrowed the grant against, which is why it is still available when no grant resolved.

    Visibility is the stricter of the question's declared scope and the scope implied by the
    restricted business domains this run *actually held*: reading another department's data does
    not become public because the question happened to be declared public.
    """
    entry = next(
        (item for item in (assets.seed.get("role_scopes") or []) if item.get("role") == caller.role),
        {},
    )
    grant = authority.grant if authority is not None else None
    effective = sorted(grant.scope.domains) if grant else []
    scope = shipped_scopes(settings)
    visibility, owner = scope.boundary(
        row.id,
        stamped=scope.declared(row.id),
        effective_domains=effective,
        exact_domains=True,
    )
    department = str(entry.get("department") or (grant.department if grant else ""))
    if owner:
        # 数据属于哪个部门优先于"谁跑了它"：受限域的归属部门才是这条轨迹的归属。
        department = owner
    return {
        "tenant": str(entry.get("tenant") or (grant.scope.tenant if grant else "")),
        "owner_subject": caller.subject,
        "owner_role": caller.role,
        "owner_department": department,
        "visibility": visibility,
        "effective_domains": effective,
    }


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
        release: dict[str, Any] | None = None,
        assets: HarnessAssets | None = None,
    ) -> AsyncIterator[RunFrame]:
        row = self.store.question(question_id)
        if row is None:
            raise UnknownQuestion(question_id)

        trace_id = new_trace_id()
        # 显式传入的资产视图优先：迭代 7 的反事实回放要在**同一条发布绑定**上换策略文档，
        # 发布锚点仍由 ``release`` 盖章，变的只是资产树内容（§4.4 的策略文档接缝）。
        assets = assets if assets is not None else (
            load_release_assets(self.settings, release) if release else (self.assets or load_harness_assets(self.settings))
        )
        caller = identity or DEFAULT_RUN_IDENTITY
        envelope = row.envelope_fields(trace_id)
        if release:
            # 服务端灰度路由在启动这一刻盖章：发布包锚点整组换成命中发布的注册值，
            # 之后这条会话的 SSE、入库轨迹与资产树都只认这一份绑定（§5.5 版本粘滞）。
            anchors = release.get("anchors") or {}
            for key, value in anchors.items():
                column = key if key.startswith("enterprise.") else f"enterprise.{key}"
                if value is not None:
                    envelope[column] = value
            # 命中发布的资产树按发布自身的发布包登记组件集；题目行仍指向基线发布包时，
            # 绑定校验会拿基线包比对候选锚点而误判版本错——灰度运行要重绑到命中的发布包。
            routed_bundle = str(anchors.get("release_bundle_id") or release.get("id") or row.bundle_id)
            if routed_bundle != row.bundle_id:
                row = replace(row, bundle_id=routed_bundle)
        # 版本锚点里的用户范围必须等于这次运行真正持有的授权，而不是发布包里声明的那一份：
        # 先解出 bundle ∩ 角色的交集，再把它写进 SSE 与入库轨迹，两者共用同一个值。
        authority: RunAuthority | None = None
        refusal: str | None = None
        try:
            authority = resolve_authority(
                settings=self.settings,
                assets=assets,
                row=row,
                envelope=envelope,
                identity=caller,
            )
        except PolicyAssemblyError as error:
            refusal = f"{type(error).__name__}: {error}"
            # 没有授权就不留下授权锚点：题目种子/发布包里声明的那一份同样不是这次运行持有的。
            envelope["enterprise.user_scope_hash"] = NO_AUTHORITY_ANCHOR
        else:
            envelope["enterprise.user_scope_hash"] = authority.grant.scope_hash
        yield RunFrame(name="started", data={"envelope": envelope})

        collector = RunCollector()
        queue: asyncio.Queue[RunFrame | None] = asyncio.Queue()
        outcome = outcome or RunOutcome()
        worker = asyncio.create_task(
            self._execute(row, trace_id, envelope, collector, queue, outcome, caller, authority, refusal, assets),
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
            **run_provenance(self.settings, assets, row, caller, authority),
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
        identity: Identity,
        authority: RunAuthority | None,
        refusal: str | None,
        assets: HarnessAssets | None = None,
    ) -> None:
        started = time.perf_counter()
        run: GovernedRun | None = None
        try:
            with self.observability.run_span(trace_id, envelope):
                if refusal is not None:
                    # 角色与发布包的作用域不兼容：内核拒绝在别人的租户下装配一个 agent，
                    # 运行以 run_error 收口，但这条被拒的轨迹仍然带着写入者自己的租户入库。
                    outcome.error = refusal
                else:
                    script = DemoScript.parse(row.script, scenario=row.scenario)
                    run = self._build_run(row, script, collector, envelope, identity, authority, assets=assets)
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
        identity: Identity,
        authority: RunAuthority | None = None,
        *,
        assets: HarnessAssets | None = None,
    ) -> GovernedRun:
        """Assemble the governed agent: the kernel owns scope, tools, prompt and gate."""
        return build_governed_run(
            settings=self.settings,
            assets=assets or self.assets or load_harness_assets(self.settings),
            store=self.store,
            row=row,
            script=script,
            collector=collector,
            envelope=envelope,
            identity=identity,
            authority=authority,
        )

    @staticmethod
    def _drain(collector: RunCollector, queue: asyncio.Queue[RunFrame | None]) -> None:
        for name, payload in collector.drain():
            queue.put_nowait(
                RunFrame(name="semantic_event", data={"name": name, "payload": payload}),
            )

    async def collect(
        self, question_id: str, *, identity: Identity | None = None, release: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        """Run to completion and return the whole frame sequence (self-check path)."""
        outcome = RunOutcome()
        frames = [frame async for frame in self.stream(question_id, identity=identity, outcome=outcome, release=release)]
        return {
            "frames": [frame.model_dump() for frame in frames],
            "terminal": frames[-1].name if frames else None,
            "trace_id": frames[-1].data.get("trace_id") if frames else None,
            "answer": outcome.answer,
            "verification": outcome.verification,
        }
