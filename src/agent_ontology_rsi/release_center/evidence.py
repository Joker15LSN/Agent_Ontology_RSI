"""签批/放量与门控判定之间的同源绑定：发布操作前重算"这条放行到底还有没有证据"。

门控吃报告，放行也必须吃**同一批、当前还在、仍然对得上活跃基线**的报告。这里只做
纯函数判定：适配器把当前账本状态装成 :class:`EvidenceIndex`（内存来自版本化种子，
PostgreSQL 来自写入事务内的 SELECT … FOR SHARE 复读），本模块回答两件事——

* ``binding_reasons``：批准签批 / 权重上调被什么证据挡住（空表=放行）；
* ``binding_view``：给 ``allowed_actions`` 与 ``ReleaseDetail.evidence`` 用的判定摘要。

否决与回退（权重下调）永不被挡——紧急止血路径不依赖证据新鲜度。规则本身无 IO，
两个适配器与 selfcheck 走同一份实现，验收可以从任一侧逐条复算。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping, Sequence

# 候选侧被拒/退役即为终态，绑定一律拒绝再放行。
CANDIDATE_TERMINAL = ("rejected", "retired")
# 判定一份配对报告"还能溯源"所需的最小锚点集。
ANCHOR_KEYS = ("snapshot_version", "dataset_version", "model_version")


@dataclass
class EvidenceIndex:
    """证据账本的当前快照（时间序，后写覆盖先写）；None 表示账本不可用。"""

    candidates: Sequence[Mapping[str, Any]] = field(default_factory=list)
    gate_runs: Sequence[Mapping[str, Any]] = field(default_factory=list)
    reports: Sequence[Mapping[str, Any]] = field(default_factory=list)
    bundles: Sequence[Mapping[str, Any]] = field(default_factory=list)
    releases: Sequence[Mapping[str, Any]] = field(default_factory=list)

    def candidate(self, candidate_id: str) -> Mapping[str, Any] | None:
        return next((row for row in self.candidates if str(row.get("id")) == candidate_id), None)

    def gate_run(self, candidate_id: str) -> Mapping[str, Any] | None:
        runs = [row for row in self.gate_runs if str(row.get("candidate_id")) == candidate_id]
        return runs[-1] if runs else None  # 适配器按时间升序交付，最新判定在最后

    def reports_for(self, candidate_id: str) -> list[Mapping[str, Any]]:
        return [row for row in self.reports if row.get("candidate_id") in (None, candidate_id)]


def binding_reasons(row: Mapping[str, Any], index: EvidenceIndex | None) -> list[str]:
    """返回挡住"批准/增量放行"的证据问题清单；空清单即放行。"""
    candidate_id = str(row.get("candidate_id") or "")
    if index is None or not candidate_id:
        return [f"绑定的候选 {candidate_id or '(空)'} 证据账本不可用，无法同源核验"]
    reasons: list[str] = []
    candidate = index.candidate(candidate_id)
    if candidate is None:
        return [f"绑定的候选 {candidate_id} 不在证据账本内"]

    status = str(candidate.get("status") or "")
    if status in CANDIDATE_TERMINAL:
        reasons.append(f"候选已{('被拒' if status == 'rejected' else '退役')}（{status}），不得批准或上调流量")

    run = index.gate_run(candidate_id)
    run_status = str((run or {}).get("status") or "missing")
    if run is None or run_status != "pass":
        reasons.append(f"候选最新门控判定为 {run_status}，不是 pass")

    stable = next((item for item in index.releases if str(item.get("status")) == "stable"), None)
    active_harness = str((stable or {}).get("harness_version") or "")
    baseline_harness = str(candidate.get("baseline_harness_version") or "")
    if stable is None or not active_harness:
        reasons.append("当前没有活跃稳定发布，无法确认复验基线")
    elif baseline_harness and active_harness != baseline_harness:
        reasons.append(
            f"候选声明的基线 {baseline_harness} 不是当前活跃基线 {active_harness}"
            f"（{(stable or {}).get('id')}），配对报告必须按活跃基线重跑"
        )

    reports = index.reports_for(candidate_id)
    for used in [str(item) for item in ((run or {}).get("measured") or {}).get("reports_used") or []]:
        side, _, set_key = used.partition("/")
        report = _find_report(reports, side, set_key)
        if report is None:
            reasons.append(f"门控引用的证据报告已缺失: {used}")
            continue
        reasons.extend(f"{used}: {problem}" for problem in _report_currency(report, side, row, active_harness))

    bundle_id = str((row.get("anchors") or {}).get("release_bundle_id") or "")
    bundle = next((item for item in index.bundles if str(item.get("release_bundle_id")) == bundle_id), None)
    if not bundle_id or bundle is None:
        reasons.append(f"发布包锚点 {bundle_id or '(空)'} 未在 release_bundle 登记")
    elif str(bundle.get("harness_version") or "") != str(row.get("harness_version") or ""):
        reasons.append(
            f"发布包 {bundle_id} 的 harness 与发布行不一致: {bundle.get('harness_version')} vs {row.get('harness_version')}"
        )

    compat = candidate.get("compatibility") or {}
    if compat.get("all_passed") is not True:
        reasons.append(f"候选兼容性未通过: {compat.get('failed') or compat.get('note') or '未登记'}")
    return reasons


def _find_report(reports: Sequence[Mapping[str, Any]], side: str, set_key: str) -> Mapping[str, Any] | None:
    for report in reports:
        if str(report.get("side")) == side and str(report.get("set_key")) == set_key:
            return report
    return None


def _report_currency(report: Mapping[str, Any], side: str, row: Mapping[str, Any], active_harness: str) -> list[str]:
    problems: list[str] = []
    for key in ANCHOR_KEYS:
        if not report.get(key):
            problems.append(f"锚点 {key} 缺失，报告不可溯源")
    if not list(report.get("seeds") or []):
        problems.append("种子列表为空，配对复验不可复现")
    harness = str(report.get("harness_version") or "")
    if side == "baseline" and active_harness and harness != active_harness:
        problems.append(f"基线侧 harness {harness or '(空)'} 不是活跃基线 {active_harness}")
    if side == "candidate" and harness and harness != str(row.get("harness_version") or ""):
        problems.append(f"候选侧 harness {harness} 与发布行 {row.get('harness_version')} 不一致")
    return problems


def binding_view(row: Mapping[str, Any], index: EvidenceIndex | None) -> dict[str, Any]:
    """供投影与 ``allowed_actions`` 使用的绑定判定摘要（无副作用）。"""
    candidate_id = row.get("candidate_id")
    if not candidate_id:
        return {"status": "unbound", "candidate_id": None, "reasons": []}
    reasons = binding_reasons(row, index)
    run = (index or EvidenceIndex()).gate_run(str(candidate_id))
    return {
        "status": "pass" if not reasons else "blocked",
        "candidate_id": str(candidate_id),
        "reasons": reasons,
        "gate_status": str((run or {}).get("status") or "missing"),
    }


__all__ = ["EvidenceIndex", "binding_reasons", "binding_view"]
