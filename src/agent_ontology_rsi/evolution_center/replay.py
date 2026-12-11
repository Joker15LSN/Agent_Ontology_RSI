"""受控离线入口之一：候选发布与活跃基线的**实况配对重跑**。

这条路径不产出门控数字——门控吃的是版本化种子里的配对复验报告；它证明的是两件
真实发生的事：

* **兼容性**：候选发布包（v2 资产树 + 候选锚点）能在真内核上装配、鉴权、完整流式
  跑完，锚点盖的是候选 bundle 的版本值——版本中心放行前的兼容性锁在这里有实跑证据；
* **对齐**：把真实轨迹事件序列（``enterprise.*`` 锚点齐全的入库面）逐题与参考轨迹
  τ* 语义对齐，产出**最早偏离步点**与责任组件，写进账本的 alignment 行。

结果按候选状态机落账（``proposed|aligned → replayed``），``actual`` 块带稳定 ID：
同候选同题集的 ``align_{candidate}_{question}_seed{n}[_dev]`` 可被验收逐字段复算。
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any, Mapping, Sequence

from ..harness import RunHarness, RunOutcome
from ..identity import Identity, authenticate, mint
from ..runtime import Settings
from .alignment import align_trajectory
from .contracts import CandidateUnavailable, InvalidEvidence
from .ledger import SeedDocument


@dataclass
class ReplaySide:
    question_id: str
    trace_id: str | None
    duration_ms: int
    answer: str
    error: str | None
    events: list[dict[str, Any]] = field(default_factory=list)

    def as_row(self) -> dict[str, Any]:
        return {
            "question_id": self.question_id,
            "trace_id": self.trace_id,
            "duration_ms": self.duration_ms,
            "answer_chars": len(self.answer),
            "status": "failed" if self.error else "succeeded",
            "events": len(self.events),
        }


def _run_identity(settings: Settings) -> Identity:
    token = mint(settings, "operator")
    identity = authenticate(settings, f"Bearer {token}")
    if identity is None:
        raise InvalidEvidence("无法为离线重跑解析 Demo 身份")
    return identity


async def _run_one(
    harness: RunHarness,
    question_id: str,
    *,
    identity: Identity,
    release: dict[str, Any] | None,
) -> ReplaySide:
    outcome = RunOutcome()
    events: list[dict[str, Any]] = []
    trace_id: str | None = None
    started = time.perf_counter()
    async for frame in harness.stream(question_id, identity=identity, outcome=outcome, release=release):
        if frame.name == "semantic_event":
            events.append({"name": frame.data.get("name"), "payload": frame.data.get("payload") or {}})
        elif frame.name in ("done", "run_error"):
            trace_id = frame.data.get("trace_id") or trace_id
    return ReplaySide(
        question_id=question_id,
        trace_id=trace_id,
        duration_ms=outcome.duration_ms or int((time.perf_counter() - started) * 1000),
        answer=outcome.answer,
        error=outcome.error,
        events=events,
    )


def candidate_release_row(candidate: Mapping[str, Any]) -> dict[str, Any]:
    """从候选登记行构造运行期 release 字典（assets/anchors 与版本中心行同源）。"""
    release = candidate.get("release") or {}
    if not release or not release.get("assets_version"):
        raise InvalidEvidence(f"候选 {candidate.get('id')} 未登记发布包资产树，无法实况重跑")
    return {
        "id": str(release.get("release_bundle_id") or candidate.get("release_bundle_id") or ""),
        "anchors": dict(release.get("anchors") or {}),
        "assets_dir": str(release["assets_dir"]),
        "assets_version": str(release["assets_version"]),
    }


async def replay_candidate(
    settings: Settings,
    ledger: Any,
    seed: SeedDocument,
    candidate_id: str,
    *,
    harness: RunHarness | None = None,
    questions: Sequence[str] | None = None,
) -> dict[str, Any]:
    """两侧各跑一遍题集：基线侧走既有 v1 资产，候选侧走登记的候选发布。"""
    candidate = ledger.candidate(candidate_id)
    if candidate is None:
        raise CandidateUnavailable(f"候选 {candidate_id} 不在账本内")
    question_ids = list(questions or candidate.get("replay_questions") or [])
    if not question_ids:
        raise InvalidEvidence(f"候选 {candidate_id} 未登记重跑题集")
    harness = harness or default_harness(settings)
    release = candidate_release_row(candidate)
    identity = _run_identity(settings)

    sides: dict[str, list[ReplaySide]] = {}
    for side, side_release in (("baseline", None), ("candidate", release)):
        sides[side] = [await _run_one(harness, qid, identity=identity, release=side_release) for qid in question_ids]

    failures = [f"{side}/{row.question_id}" for side, rows in sides.items() for row in rows if row.error]
    compatibility = {
        "all_passed": not failures,
        "failed": failures,
        "note": f"候选发布 {release['id']} 在真内核完成 {len(question_ids) * 2} 次配对重跑" if not failures else "存在失败运行",
        "envelope_stamped": not failures and all(row.events for rows in sides.values() for row in rows),
        "evidence_source": "live-replay",
    }
    references = seed.references
    alignment_rows: list[dict[str, Any]] = []
    for row in sides["candidate"]:
        reference = references.get(row.question_id)
        if reference is None or row.trace_id is None:
            continue
        alignment_rows.append(
            align_trajectory(
                candidate_id,
                row.question_id,
                str(row.trace_id),
                row.events,
                reference,
                seed=int(candidate.get("seed") or 0),
            )
        )
    actual = {
        "status": "live-replay-compatibility",
        "measured": {
            "live_runs": sum(len(rows) for rows in sides.values()),
            "divergences": sum(1 for row in alignment_rows if row.get("diverged")),
            "compatibility": "pass" if compatibility["all_passed"] else "fail",
        },
        "prediction_checks": [],
        "live_replay": {
            "seed": int(candidate.get("seed") or 0),
            "questions": question_ids,
            "compatibility": compatibility,
            "sides": {side: [row.as_row() for row in rows] for side, rows in sides.items()},
        },
    }
    ledger.record_replay(candidate_id, alignments=alignment_rows, actual=actual)
    return {"candidate_id": candidate_id, "compatibility": compatibility, "alignments": alignment_rows, "actual": actual}


def default_harness(settings: Settings) -> RunHarness:
    """离线入口自建的完整执行面：与 ``run-demo`` 同一 store/observability 装配。"""
    from ..store import build_store
    from ..telemetry import Observability

    store = build_store(settings)
    return RunHarness(
        settings=settings,
        store=store,
        observability=Observability.install(
            enabled=settings.observability_enabled,
            endpoint=settings.otel_endpoint,
            service_name=settings.service_name,
            spool=store.spool_observation,
        ),
    )


__all__ = ["ReplaySide", "candidate_release_row", "default_harness", "replay_candidate"]
