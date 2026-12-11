"""受控离线入口之一：候选发布与活跃基线的**实况配对重跑**。

重跑证明的是下面几件真实发生的事，而不只是装配得起来：

* **兼容性**：候选发布包（v2 资产树 + 候选锚点）能在真内核上装配、鉴权、完整流式
  跑完；`AnswerBlocked` 这类**预期内的业务拦截**按登记预期计通过，不折进兼容性失败——
  拦截本身就是被测行为；意外异常与"预期被拦截却放行/预期放行却改口"才算失败。
* **发布级配对报告**：矩阵两侧各产出一条 ``set_key="release"`` 的报告行，锚点
  （快照/题库/模型/harness）逐字段取自**真运行**的 started 封套，seed、题项、
  (question, seed) 配对、评测批次号与题量齐全——版本中心的放行证据由此可回溯到实跑，
  而不是只引用种子里的静态数字。
* **绑定声明的只读快照**：业务事实读取被钉在候选发布锚点声明的 ``data_snapshot``
  冻结投影（``frozen.*``，随 bootstrap 物化）上，两侧读到的是同一份快照内容——
  事后改活表不会改写已声明快照的证据；快照未冻结或封套与声明不符即报可理解失败。
* **预测核对**：候选声明的"域内不退化"（经营 + 员工两域）用两侧实跑通过率之差重算，
  写进 ``actual.prediction_checks``，门控的 ``non_regression:*`` 核对优先取这份实测值。

结果按候选状态机落账（``proposed|aligned → replayed``），报告与 ``actual`` 带稳定 ID：
同候选同 seed 的 ``rep_live_{candidate}_{side}_release`` 可被验收逐字段复算。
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

# 实况矩阵：两侧都必须只差 harness 一代——题集全部登记在活跃稳定发布的发布包上
# （基线封套 H_iter5），覆盖经营（contract_ops）与员工（hr_org）两个域。
# `expect` 是登记的可复算预期：q_d05_caliber_block 的强制口径拦截本身就是 D05/D06
# 的被测行为，两侧都应当以 AnswerBlocked 收口。
LIVE_MATRIX: tuple[dict[str, Any], ...] = (
    {"question_id": "q_d05_caliber_fix", "domain": "contract_ops", "expect": "verified"},
    {"question_id": "q_d05_caliber_block", "domain": "contract_ops", "expect": "blocked"},
    {"question_id": "q_d05_hr_headcount", "domain": "hr_org", "expect": "verified"},
)
_MATRIX_BY_ID = {str(row["question_id"]): row for row in LIVE_MATRIX}
_ANCHOR_FIELDS = {
    "snapshot_version": "enterprise.data_snapshot",
    "dataset_version": "enterprise.evaluation_version",
    "model_version": "enterprise.model_version",
    "harness_version": "enterprise.harness_version",
}
# 域内退化容忍：与门控 max_global_reg_drop 同一口径（百分点）。
NON_REGRESSION_FLOOR_PP = -1.0


@dataclass
class SnapshotBoundStore:
    """把实况重跑的业务事实读取钉到声明的冻结快照；其余能力透传原 store。

    接口与 store 协议同形（``contract_metric``/``headcount_metric`` 签名不变），
    内核与核验层感知不到替换——这是"两侧实际读到同一份声明快照"的唯一收口点。
    快照未冻结时底层适配器抛带指引的 LookupError，而不是静默读活表。
    """

    base: Any
    data_snapshot: str

    def contract_metric(self, region: str, signed_year: int, caliber: str) -> dict[str, Any]:
        return self.base.frozen_contract_metric(self.data_snapshot, region, signed_year, caliber)

    def headcount_metric(self, unit: str, period: str, caliber: str) -> dict[str, Any]:
        return self.base.frozen_headcount_metric(self.data_snapshot, unit, period, caliber)

    def __getattr__(self, name: str) -> Any:
        return getattr(self.base, name)


@dataclass
class ReplaySide:
    question_id: str
    trace_id: str | None
    duration_ms: int
    answer: str
    error: str | None
    events: list[dict[str, Any]] = field(default_factory=list)
    envelope: dict[str, Any] = field(default_factory=dict)

    @property
    def observed(self) -> str:
        """真运行的收口语义：放行 / 预期拦截 / 意外失败，三者互斥。"""
        if self.error is None:
            return "verified"
        return "blocked" if self.error.startswith("AnswerBlocked") else "failed"

    def as_row(self) -> dict[str, Any]:
        row = {
            "question_id": self.question_id,
            "trace_id": self.trace_id,
            "duration_ms": self.duration_ms,
            "answer_chars": len(self.answer),
            "status": self.observed,
            "events": len(self.events),
        }
        if self.error and self.observed == "failed":
            row["error"] = self.error
        return row


def _run_identity(settings: Settings) -> Identity:
    """重跑身份取口径权威 Owner：两域题集都要能真取数，租户由服务端映射判定。

    用宽权限身份跑证据是刻意的——证据要证明"装配/核验在权威口径下成立"，而不是
    某个受限角色恰好被放行；无权拦截在迭代 5 已有独立用例。
    """
    token = mint(settings, "authoritative_owner")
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
    envelope: dict[str, Any] = {}
    started = time.perf_counter()
    async for frame in harness.stream(question_id, identity=identity, outcome=outcome, release=release):
        if frame.name == "started":
            envelope = dict(frame.data.get("envelope") or {})
        elif frame.name == "semantic_event":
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
        envelope=envelope,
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


def _token_cost(prompt: str, answer: str) -> float:
    from ..demo_model import estimate_tokens

    return round((estimate_tokens(prompt) + estimate_tokens(answer)) / 1000.0, 2)


def _declared_snapshot(candidate: Mapping[str, Any]) -> str:
    """候选发布锚点声明的只读快照版本——实况配对复验唯一的读取口径。"""
    declared = str(((candidate.get("release") or {}).get("anchors") or {}).get("data_snapshot") or "")
    if not declared:
        raise InvalidEvidence(
            f"候选 {candidate.get('id')} 的发布锚点未声明 data_snapshot；"
            "实况配对复验必须绑定一个只读快照口径，拒绝在未冻结的业务活表上出证据"
        )
    return declared


def _side_anchors(rows: Sequence[ReplaySide], declared_snapshot: str) -> dict[str, str]:
    """一侧的发布级锚点=真运行封套的一致值；矩阵内部不一致即证据不可溯源，直接拒绝落账。

    快照列还须等于候选声明的只读快照——读到别的口径（或未冻结回填活表）的运行
    不能进发布级报告。
    """
    anchors: dict[str, str] = {}
    for key, column in _ANCHOR_FIELDS.items():
        values = {str(row.envelope.get(column) or "") for row in rows}
        if len(values) != 1 or "" in values:
            raise InvalidEvidence(f"实况矩阵锚点 {key} 在运行封套里不一致或缺失: {sorted(values)}")
        anchors[key] = values.pop()
    if anchors["snapshot_version"] != declared_snapshot:
        raise InvalidEvidence(
            f"运行封套快照 {anchors['snapshot_version']} 与候选声明的只读快照 "
            f"{declared_snapshot} 不一致，配对证据不可混用"
        )
    return anchors


def _release_report(
    candidate_id: str,
    side: str,
    rows: Sequence[ReplaySide],
    *,
    seed: int,
    batch_id: str,
    declared_snapshot: str,
) -> dict[str, Any]:
    matrix_rows = [row for row in rows if row.question_id in _MATRIX_BY_ID]
    anchors = _side_anchors(matrix_rows, declared_snapshot)
    items = [
        {
            "question_id": row.question_id,
            "seed": seed,
            "passed": row.observed == _MATRIX_BY_ID[row.question_id]["expect"],
            "observed": row.observed,
            "expected": _MATRIX_BY_ID[row.question_id]["expect"],
            "cluster": _MATRIX_BY_ID[row.question_id]["domain"],
            "duration_ms": row.duration_ms,
            "token_cost": _token_cost("", row.answer),
            "trace_id": row.trace_id,
        }
        for row in matrix_rows
    ]
    passed = sum(1 for item in items if item["passed"])
    return {
        "id": f"rep_live_{candidate_id}_{side}_release",
        "candidate_id": candidate_id,
        "side": side,
        "set_key": "release",
        "eval_batch_id": batch_id,
        **anchors,
        "seeds": [seed],
        "items": items,
        "aggregate": {
            "pass_rate": round(100.0 * passed / len(items), 2) if items else 0.0,
            "item_count": len(items),
        },
    }


def _domain_pass_rate(report: Mapping[str, Any]) -> dict[str, float]:
    rates: dict[str, list[int]] = {}
    for item in report.get("items") or []:
        bucket = rates.setdefault(str(item.get("cluster") or ""), [0, 0])
        bucket[1] += 1
        bucket[0] += 1 if item.get("passed") else 0
    return {domain: 100.0 * hit / total for domain, (hit, total) in rates.items() if total}


def _prediction_checks(baseline: Mapping[str, Any], candidate: Mapping[str, Any]) -> list[dict[str, Any]]:
    """发布级实测的"域内不退化"核对：候选相对活跃基线的逐域通过率差。"""
    base = _domain_pass_rate(baseline)
    cand = _domain_pass_rate(candidate)
    checks: list[dict[str, Any]] = []
    for domain in sorted(set(base) & set(cand)):
        delta = round(cand[domain] - base[domain], 2)
        checks.append({
            "key": f"non_regression:{domain}",
            "predicted": f">= {NON_REGRESSION_FLOOR_PP} pp",
            "measured": delta,
            "met": delta >= NON_REGRESSION_FLOOR_PP,
            "baseline_pass_rate": base[domain],
            "candidate_pass_rate": cand[domain],
        })
    return checks


async def replay_candidate(
    settings: Settings,
    ledger: Any,
    seed: SeedDocument,
    candidate_id: str,
    *,
    harness: RunHarness | None = None,
    questions: Sequence[str] | None = None,
) -> dict[str, Any]:
    """两侧各跑一遍（实况矩阵 ∪ 候选重跑题集），落账发布级配对报告与预测核对。"""
    candidate = ledger.candidate(candidate_id)
    if candidate is None:
        raise CandidateUnavailable(f"候选 {candidate_id} 不在账本内")
    focus_ids = list(questions or candidate.get("replay_questions") or [])
    if not focus_ids:
        raise InvalidEvidence(f"候选 {candidate_id} 未登记重跑题集")
    question_ids = list(dict.fromkeys([str(row["question_id"]) for row in LIVE_MATRIX] + focus_ids))
    declared_snapshot = _declared_snapshot(candidate)
    try:
        harness = harness or default_harness(settings, data_snapshot=declared_snapshot)
    except LookupError as error:  # 快照未冻结：报可理解的失败，不开跑
        raise InvalidEvidence(str(error)) from error
    release = candidate_release_row(candidate)
    identity = _run_identity(settings)
    replay_seed = int(candidate.get("seed") or 0)
    batch_id = f"live-{candidate_id}-{replay_seed}"

    sides: dict[str, list[ReplaySide]] = {}
    for side, side_release in (("baseline", None), ("candidate", release)):
        sides[side] = [await _run_one(harness, qid, identity=identity, release=side_release) for qid in question_ids]

    failures: list[str] = []
    for side, rows in sides.items():
        for row in rows:
            expected = _MATRIX_BY_ID.get(row.question_id, {}).get("expect")
            if row.observed == "failed" or (expected is not None and row.observed != expected):
                failures.append(f"{side}/{row.question_id}")
    compatibility = {
        "all_passed": not failures,
        "failed": failures,
        "note": (
            f"候选发布 {release['id']} 在真内核完成 {len(question_ids) * 2} 次配对重跑"
            if not failures else "存在失败运行或预期偏离"
        ),
        "envelope_stamped": not failures and all(row.events for rows in sides.values() for row in rows),
        "blocked_expected": sorted(
            f"{side}/{row.question_id}"
            for side, rows in sides.items()
            for row in rows
            if row.observed == "blocked"
        ),
        "evidence_source": "live-replay",
    }

    release_reports = {
        side: _release_report(candidate_id, side, rows, seed=replay_seed, batch_id=batch_id,
                              declared_snapshot=declared_snapshot)
        for side, rows in sides.items()
    }
    for report in release_reports.values():
        ledger.record_report(report)
    prediction_checks = _prediction_checks(release_reports["baseline"], release_reports["candidate"])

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
                seed=replay_seed,
            )
        )
    actual = {
        "status": "live-replay-verified" if compatibility["all_passed"] else "live-replay-compatibility",
        "measured": {
            "live_runs": sum(len(rows) for rows in sides.values()),
            "divergences": sum(1 for row in alignment_rows if row.get("diverged")),
            "compatibility": "pass" if compatibility["all_passed"] else "fail",
        },
        "prediction_checks": prediction_checks,
        "live_replay": {
            "seed": replay_seed,
            "batch_id": batch_id,
            "declared_snapshot": declared_snapshot,
            "questions": question_ids,
            "matrix": [dict(row) for row in LIVE_MATRIX],
            "release_report_ids": [report["id"] for report in release_reports.values()],
            "compatibility": compatibility,
            "sides": {side: [row.as_row() for row in rows] for side, rows in sides.items()},
        },
    }
    ledger.record_replay(candidate_id, alignments=alignment_rows, actual=actual)
    return {
        "candidate_id": candidate_id,
        "compatibility": compatibility,
        "release_reports": [report["id"] for report in release_reports.values()],
        "prediction_checks": prediction_checks,
        "alignments": alignment_rows,
        "actual": actual,
    }


def default_harness(settings: Settings, *, data_snapshot: str | None = None) -> RunHarness:
    """离线入口自建的完整执行面：与 ``run-demo`` 同一 store/observability 装配。

    给定 ``data_snapshot`` 时业务事实读取改走该快照的冻结投影（:class:`SnapshotBoundStore`），
    并在起跑前确认快照已冻结——未冻结直接报可理解的失败，而不是拿活表数据冒充快照证据。
    """
    from ..store import build_store
    from ..telemetry import Observability

    store = build_store(settings)
    if data_snapshot:
        assert_frozen = getattr(store, "assert_frozen_snapshot", None)
        if assert_frozen is not None:
            assert_frozen(data_snapshot)
        store = SnapshotBoundStore(store, data_snapshot)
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


__all__ = [
    "LIVE_MATRIX",
    "NON_REGRESSION_FLOOR_PP",
    "ReplaySide",
    "SnapshotBoundStore",
    "candidate_release_row",
    "default_harness",
    "replay_candidate",
]
