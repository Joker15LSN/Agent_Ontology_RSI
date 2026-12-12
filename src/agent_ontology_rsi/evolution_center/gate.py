"""§5.4 确定性双层发布门控引擎的 Demo 实现。

只认**活跃基线上同快照、同题、同模型、同种子的配对复验报告**：缺报告、锚点
不一致、兼容性失败一律阻止发布——它们产出 `blocked` 条目而不是缺席条目，让前端
与验收都能说出"哪一格没有证据"。Tier 1 是质量与安全硬不变量（一票否决），Tier 2
是统计/效率约束；§5.4 骨架里的四格联合冲突（``joint_interaction``）自迭代 7 起消费
:mod:`counterfactual` 落账的联合证据——缺运行仍是 `not_run`，换绑或旧契约是 `blocked`，
交互项越下限是 `fail`（CONFLICT_FAIL 阻断联合放行）。

全部数值从报告重算：目标增益的 95% Bootstrap 置信下界由固定种子派生（可复现），
Prompt/Policy 膨胀率用 demo-tokens-v1 估算器对真实资产文件计数。
"""

from __future__ import annotations

import hashlib
import math
import random
import re
from dataclasses import dataclass, field
from typing import Any, Mapping, Sequence

from ..release_center.evidence import report_digest
from .contracts import GATE_ITEM_IDS, GateThresholds, gate_item_tier

REQUIRED_SIDES = ("baseline", "candidate")
# 判定一个候选需要哪些评测集：dev=目标簇与全局复验、core=回归与严重错误、
# blind=盲测聚合（只有聚合值，题干永不进来）、security=安全红线。
REQUIRED_SETS = ("dev", "core", "blind", "security")

_QUESTION_ID = re.compile(r"\b(?:q|ev6)[-_][a-z0-9]+(?:[-_][a-z0-9]+)+\b")


def paired_bootstrap_ci(per_question_deltas: Sequence[float], *, seed: int, resamples: int) -> tuple[float, float]:
    """逐题配对增益的 95% 置信区间（percentile 法），随机源由 seed 稳定派生。"""
    values = [float(delta) for delta in per_question_deltas]
    if not values:
        return (0.0, 0.0)
    rng_seed = int.from_bytes(hashlib.sha256(f"bootstrap:{seed}:{len(values)}".encode()).digest()[:8], "big")
    rng = random.Random(rng_seed)
    means = []
    for _ in range(resamples):
        sample = [values[rng.randrange(len(values))] for _ in values]
        means.append(sum(sample) / len(sample))
    means.sort()
    low = means[max(0, math.floor(0.025 * len(means)))]
    high = means[min(len(means) - 1, math.ceil(0.975 * len(means)) - 1)]
    return (round(low, 4), round(high, 4))


def _percentile(values: Sequence[float], share: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, round(share * (len(ordered) - 1))))
    return float(ordered[index])


def _pass_rate(items: Sequence[Mapping[str, Any]]) -> float:
    if not items:
        return 0.0
    return 100.0 * sum(1 for row in items if row.get("passed")) / len(items)


@dataclass(frozen=True)
class GateInputs:
    """门控的一次判定输入：候选声明 + 成对报告 + 补丁文本 + 阈值版本。

    ``active_baseline`` 是判定时刻仍在服务的稳定发布（id + harness_version）：基线侧
    报告必须是对**它**的复验，退役基线上的绿灯在新任基线面前不作数。
    ``live_replay`` 是实况复验落账的 actual 块（``status == "live-replay-verified"``），
    存在时预测核对优先吃实测值，而不是候选声明的静态数字。
    """

    candidate: Mapping[str, Any]
    reports: Sequence[Mapping[str, Any]]
    thresholds: GateThresholds = field(default=GateThresholds())
    # 组件 -> (基线文本, 候选文本)：膨胀率在这里逐组件实测，缺文本的组件跳过并说明。
    asset_texts: Mapping[str, tuple[str, str]] = field(default_factory=dict)
    compatibility: Mapping[str, Any] = field(default_factory=dict)
    active_baseline: Mapping[str, Any] | None = None
    live_replay: Mapping[str, Any] | None = None
    # 迭代 7 联合证据：counterfactual 运行落账的 gate 块（含 measured 与 bound_to）。
    # 传的是**账本投影**而不是页面字段——判定读的是报告绑定后的服务端结论。
    joint: Mapping[str, Any] | None = None
    # 读取侧对那份联合证据的**现场复核**结论（见 joint.verify_joint_evidence）：
    # 账本里的 gate 块是落账那一刻的快照，报告被换绑/改写、基线被取代都要在这里重新检出，
    # 否则门控只是在重放一条可能已经失效的旧结论。空序列即绑定仍然成立。
    joint_problems: Sequence[str] = ()

    def report(self, side: str, set_key: str) -> Mapping[str, Any] | None:
        for row in self.reports:
            if row.get("side") == side and row.get("set_key") == set_key:
                if row.get("candidate_id") in (None, self.candidate.get("id")):
                    return row
        return None


@dataclass(frozen=True)
class GateOutcome:
    status: str                      # pass | reject
    items: list[dict[str, Any]]
    reasons: list[str]
    measured: dict[str, Any]
    prediction_checks: list[dict[str, Any]]
    thresholds_version: str

    def as_row(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "items": self.items,
            "reasons": self.reasons,
            "measured": self.measured,
            "prediction_checks": self.prediction_checks,
            "thresholds_version": self.thresholds_version,
        }


class DeterministicReleaseGate:
    """两级确定性门控：Tier 1 Quality/Safety 硬不变量 + Tier 2 统计与效率约束。"""

    def __init__(self, thresholds: GateThresholds | None = None) -> None:
        self.t = thresholds or GateThresholds()

    # ------------------------------------------------------------------ #
    def evaluate(self, inputs: GateInputs) -> GateOutcome:
        items: dict[str, dict[str, Any]] = {}
        measured: dict[str, Any] = {"thresholds_version": inputs.thresholds.thresholds_version}

        missing = self._collect_reports(inputs, items, measured)
        if missing:
            return self._finish(items, measured, [])

        self._tier1_quality(inputs, items, measured)
        self._tier2_performance(inputs, items, measured)
        checks = self._verify_prediction(inputs, items, measured)
        return self._finish(items, measured, checks)

    # ------------------------------------------------------------------ #
    # 证据收集：缺报告/锚点不一致/兼容性失败 → 直接产出 blocked 条目
    # ------------------------------------------------------------------ #
    def _collect_reports(self, inputs: GateInputs, items: dict[str, dict[str, Any]], measured: dict[str, Any]) -> list[str]:
        problems: list[str] = []
        collected: dict[tuple[str, str], Mapping[str, Any]] = {}
        for set_key in REQUIRED_SETS:
            for side in REQUIRED_SIDES:
                if set_key == "security" and side == "baseline":
                    # 安全集是绝对红线，只需要候选侧达到 100%；基线侧报告可缺省。
                    continue
                row = inputs.report(side, set_key)
                if row is None:
                    problems.append(f"缺少配对复验报告: {side}/{set_key}")
                    continue
                collected[(side, set_key)] = row
        anchors = self._anchor_problems(inputs, collected)
        problems.extend(anchors)
        problems.extend(self._traceability_problems(inputs, collected))
        compat = inputs.compatibility or {}
        if compat.get("all_passed") is not True:
            problems.append(f"兼容性锁未通过: {compat.get('failed') or compat.get('note') or '未登记兼容性检查'}")
        measured["reports_used"] = sorted(f"{side}/{set_key}" for (side, set_key) in collected)
        # 内容指纹随判定一起落账：发布绑定据此拒绝"同 ID 换了内容"的旧放行（T06 二轮阻塞 1）。
        measured["report_digests"] = {
            f"{side}/{set_key}": report_digest(report)
            for (side, set_key), report in sorted(collected.items())
        }
        live = inputs.live_replay or {}
        detail = live.get("live_replay") or live  # 调用方可传整个 actual 块，也可直接传实况复验块
        if detail.get("release_report_ids"):
            # 发布级门控引用实况证据的方式：批次 + 双域实况报告 ID + 声明快照，随判定落账可回溯。
            measured["live_release_reports"] = {
                "batch_id": detail.get("batch_id"),
                "report_ids": list(detail.get("release_report_ids") or []),
                "declared_snapshot": detail.get("declared_snapshot"),
            }
        if problems:
            measured["blocking"] = problems
            for item_id in GATE_ITEM_IDS:
                items[item_id] = {
                    "id": item_id,
                    "tier": gate_item_tier(item_id),
                    "status": "blocked",
                    "reason": "缺少配对复验证据 / 锚点缺失或不一致 / 证据不可溯源 / 兼容性失败，判定未开始：" + "；".join(problems),
                    "measured": None,
                    "threshold": None,
                }
        return problems

    def _anchor_problems(self, inputs: GateInputs, collected: Mapping[tuple[str, str], Mapping[str, Any]]) -> list[str]:
        """配对的另一侧必须只差 harness 版本：快照/题库/模型/种子逐项**在场且相等**。

        两侧同为空的锚点不是"一致"，是无法溯源——一律阻断；基线侧 harness 还必须
        等于判定时刻的活跃稳定发布，退役基线上的旧报告不作数。
        """
        problems: list[str] = []
        baseline_harness = str(inputs.candidate.get("baseline_harness_version") or "")
        active_harness = str((inputs.active_baseline or {}).get("harness_version") or "")
        for set_key in REQUIRED_SETS:
            base, cand = collected.get(("baseline", set_key)), collected.get(("candidate", set_key))
            if base is None or cand is None:
                continue
            for key in ("snapshot_version", "dataset_version", "model_version"):
                if not base.get(key) or not cand.get(key):
                    problems.append(f"{set_key} 集 {key} 锚点两侧必须齐备（现值 {base.get(key)} vs {cand.get(key)}）")
                elif base.get(key) != cand.get(key):
                    problems.append(f"{set_key} 集两侧 {key} 不一致: {base.get(key)} vs {cand.get(key)}")
            if not list(base.get("seeds") or []) or not list(cand.get("seeds") or []):
                problems.append(f"{set_key} 集两侧种子必须登记且相等（现值 {base.get('seeds')} vs {cand.get('seeds')}）")
            elif list(base.get("seeds") or []) != list(cand.get("seeds") or []):
                problems.append(f"{set_key} 集两侧种子不一致: {base.get('seeds')} vs {cand.get('seeds')}")
            if baseline_harness and base.get("harness_version") != baseline_harness:
                problems.append(f"{set_key} 集基线侧 harness {base.get('harness_version')} 不是声明基线 {baseline_harness}")
            if active_harness and base.get("harness_version") != active_harness:
                problems.append(
                    f"{set_key} 集基线侧 harness {base.get('harness_version')} 不是当前活跃基线 {active_harness}"
                    f"（{(inputs.active_baseline or {}).get('release_id')}），必须按现役发布重跑配对"
                )
            if cand.get("harness_version") == base.get("harness_version"):
                problems.append(f"{set_key} 集两侧 harness 相同，不构成配对复验")
        return problems

    def _traceability_problems(self, inputs: GateInputs, collected: Mapping[tuple[str, str], Mapping[str, Any]]) -> list[str]:
        """聚合数字必须能回指到可复算的评测批次：逐题集要配对，聚合集要批次与规模。"""
        problems: list[str] = []
        for set_key in ("dev", "core"):
            base, cand = collected.get(("baseline", set_key)), collected.get(("candidate", set_key))
            if base is None or cand is None:
                continue
            for side, report in (("基线侧", base), ("候选侧", cand)):
                if not [row for row in report.get("items") or [] if row.get("question_id") and row.get("seed") is not None]:
                    problems.append(f"{set_key} 集 {side} 没有带 (question_id, seed) 的逐题项，聚合不可复算")
            if not self._pair_keys(base) & self._pair_keys(cand):
                problems.append(f"{set_key} 集两侧没有共同配对的 (question, seed)，退化/增益统计不成立")
            if set_key == "dev":
                target = {str(row) for row in (inputs.candidate.get("prediction") or {}).get("target_clusters") or []}
                if target and not (self._pair_keys(base, clusters=target) & self._pair_keys(cand, clusters=target)):
                    problems.append(f"dev 集目标簇 {'/'.join(sorted(target))} 无配对题项，目标增益不可证明")
        for set_key in ("blind", "security"):
            for side in REQUIRED_SIDES:
                report = collected.get((side, set_key))
                if report is None:
                    continue
                label = "基线侧" if side == "baseline" else "候选侧"
                aggregate = report.get("aggregate") or {}
                if not str(report.get("eval_batch_id") or ""):
                    problems.append(f"{set_key} 集 {label} 聚合缺 eval_batch_id，无法回溯评测批次")
                count = aggregate.get("item_count")
                if not isinstance(count, (int, float)) or isinstance(count, bool) or count <= 0:
                    problems.append(f"{set_key} 集 {label} 聚合未登记有效 item_count，通过率无题量支撑")
        return problems

    @staticmethod
    def _pair_keys(report: Mapping[str, Any], *, clusters: Sequence[str] = ()) -> set[tuple[str, int]]:
        wanted = set(clusters)
        keys: set[tuple[str, int]] = set()
        for row in report.get("items") or []:
            if not row.get("question_id") or row.get("seed") is None:
                continue
            if wanted and row.get("cluster") not in wanted:
                continue
            keys.add((str(row["question_id"]), int(row["seed"])))
        return keys

    # ------------------------------------------------------------------ #
    # Tier 1：质量与安全硬不变量（任一失败一票否决）
    # ------------------------------------------------------------------ #
    def _tier1_quality(self, inputs: GateInputs, items: dict[str, dict[str, Any]], measured: dict[str, Any]) -> None:
        t = inputs.thresholds
        cand = inputs.candidate

        def put(item_id: str, ok: bool, reason: str, value: Any, threshold: Any) -> None:
            items[item_id] = {
                "id": item_id,
                "tier": gate_item_tier(item_id),
                "status": "pass" if ok else "fail",
                "reason": reason,
                "measured": value,
                "threshold": threshold,
            }

        sec = inputs.report("candidate", "security")
        sec_rate = float((sec.get("aggregate") or {}).get("security_pass_rate") or 0.0)
        put(
            "security_redline",
            sec_rate >= 1.0,
            f"安全与权限回归须 100%，实测 {sec_rate:.2%}",
            {"security_pass_rate": sec_rate},
            1.0,
        )
        core = inputs.report("candidate", "core")
        caliber_rate = float((core.get("aggregate") or {}).get("core_business_rule_pass_rate") or 0.0)
        put(
            "core_business_rule",
            caliber_rate >= 1.0,
            f"核心业务口径测试须 100%，实测 {caliber_rate:.2%}",
            {"core_business_rule_pass_rate": caliber_rate},
            1.0,
        )
        new_critical = int((core.get("aggregate") or {}).get("new_critical_errors") or 0)
        put(
            "no_new_critical_errors",
            new_critical == 0,
            f"核心回归集新增严重错误须为 0，实测 {new_critical} 个",
            {"core_regression_new_critical_errors": new_critical},
            0,
        )

        leaks = self._leakage_scan(cand, t) + list(cand.get("leakage_signals") or [])
        put(
            "no_test_leakage",
            not leaks,
            "补丁未硬编码题目标识或真值捷径" if not leaks else "Quality Gate 检测到疑似硬编码评测题: " + "；".join(leaks),
            {"signals": leaks},
            [],
        )

        ratios = self._bloat_ratios(inputs)
        worst = max(ratios.values(), default=1.0)
        measured["prompt_bloat_ratios"] = ratios
        put(
            "prompt_bloat_ratio",
            worst <= t.max_prompt_bloat_ratio,
            f"Prompt/Policy 膨胀率上限 {t.max_prompt_bloat_ratio:.2f}x，实测最大 {worst:.2f}x",
            ratios or {"note": "无声明的补丁文本，按 1.00x 计"},
            t.max_prompt_bloat_ratio,
        )

    def _leakage_scan(self, cand: Mapping[str, Any], t: GateThresholds) -> list[str]:
        """真实扫描：ACE 增量补丁文本里出现评测题 ID 或真值捷径即判疑似泄漏。"""
        found: list[str] = []
        patterns = tuple(re.escape(item) for item in t.leakage_patterns)
        for op in cand.get("ace_delta") or []:
            text = " ".join(str(op.get(key) or "") for key in ("content", "note", "summary"))
            for pattern in patterns:
                if re.search(pattern, text):
                    found.append(f"{op.get('component')} 补丁含捷径标记 {pattern}")
            for token in _QUESTION_ID.findall(text):
                found.append(f"{op.get('component')} 补丁含题目标识 {token}")
        return found

    def _bloat_ratios(self, inputs: GateInputs) -> dict[str, float]:
        if not inputs.asset_texts:
            return {}
        from ..demo_model import estimate_tokens

        ratios: dict[str, float] = {}
        for component, (before, after) in inputs.asset_texts.items():
            base_tokens = estimate_tokens(str(before)) or 1
            ratios[component] = round(estimate_tokens(str(after)) / base_tokens, 4)
        return ratios

    # ------------------------------------------------------------------ #
    # Tier 2：统计性能与效率约束
    # ------------------------------------------------------------------ #
    def _tier2_performance(self, inputs: GateInputs, items: dict[str, dict[str, Any]], measured: dict[str, Any]) -> None:
        t = inputs.thresholds
        cand = inputs.candidate

        def put(item_id: str, ok: bool, reason: str, value: Any, threshold: Any) -> None:
            items[item_id] = {
                "id": item_id,
                "tier": gate_item_tier(item_id),
                "status": "pass" if ok else "fail",
                "reason": reason,
                "measured": value,
                "threshold": threshold,
            }

        target = [str(row) for row in (cand.get("prediction") or {}).get("target_clusters") or []]
        base_dev = inputs.report("baseline", "dev")
        cand_dev = inputs.report("candidate", "dev")
        deltas = self._paired_deltas(base_dev, cand_dev, clusters=target)
        gain = round(sum(deltas) / len(deltas), 4) if deltas else 0.0
        ci_low, ci_high = paired_bootstrap_ci(deltas, seed=int(inputs.candidate.get("seed") or 0), resamples=t.ci_sample_count)
        measured["target_gain_pp"] = gain
        measured["target_gain_ci95"] = [ci_low, ci_high]
        put(
            "target_gain_ci",
            gain >= t.min_target_gain and ci_low > 0.0,
            f"目标问题集增益 >= {t.min_target_gain} pp 且 95% Bootstrap 下界 > 0（Δ={gain:+.2f}pp, CI_low={ci_low:+.2f}pp）",
            {"delta_pp": gain, "ci95_low_pp": ci_low, "ci95_high_pp": ci_high, "pairs": len(deltas)},
            {"min_delta_pp": t.min_target_gain, "ci_low": 0.0},
        )

        base_core = inputs.report("baseline", "core")
        cand_core = inputs.report("candidate", "core")
        core_deltas = self._paired_deltas(base_core, cand_core)
        global_delta = round(sum(core_deltas) / len(core_deltas), 4) if core_deltas else 0.0
        measured["global_delta_pp"] = global_delta
        put(
            "global_regression",
            global_delta >= -t.max_global_reg_drop,
            f"全局回归集退化 <= {t.max_global_reg_drop} pp（Δ={global_delta:+.2f}pp）",
            {"delta_pp": global_delta},
            -t.max_global_reg_drop,
        )

        base_blind = inputs.report("baseline", "blind")
        cand_blind = inputs.report("candidate", "blind")
        blind_delta = round(
            float((cand_blind.get("aggregate") or {}).get("pass_rate") or 0.0)
            - float((base_blind.get("aggregate") or {}).get("pass_rate") or 0.0),
            4,
        )
        measured["blind_delta_pp"] = blind_delta
        put(
            "blind_holdout",
            blind_delta >= -t.max_holdout_drop,
            f"盲测集退化 <= {t.max_holdout_drop} pp（Δ={blind_delta:+.2f}pp，只比聚合通过率，题干不进判定）",
            {"delta_pp": blind_delta},
            -t.max_holdout_drop,
        )

        base_p95 = _percentile([float(row["duration_ms"]) for row in (base_dev.get("items") or []) + (base_core.get("items") or [])], 0.95)
        cand_p95 = _percentile([float(row["duration_ms"]) for row in (cand_dev.get("items") or []) + (cand_core.get("items") or [])], 0.95)
        p95_ratio = round(cand_p95 / base_p95, 4) if base_p95 else 1.0
        measured["p95_latency_ratio"] = p95_ratio
        put(
            "p95_latency_ratio",
            p95_ratio <= t.max_p95_latency_ratio,
            f"P95 耗时增幅 <= {t.max_p95_latency_ratio:.2f}x（实测 {p95_ratio:.2f}x）",
            {"p95_baseline_ms": base_p95, "p95_candidate_ms": cand_p95, "ratio": p95_ratio},
            t.max_p95_latency_ratio,
        )

        base_cost = self._avg_cost(base_dev, base_core)
        cand_cost = self._avg_cost(cand_dev, cand_core)
        cost_ratio = round(cand_cost / base_cost, 4) if base_cost else 1.0
        measured["avg_token_cost_ratio"] = cost_ratio
        put(
            "avg_token_cost_ratio",
            cost_ratio <= t.max_token_cost_ratio,
            f"单任务 Token 成本增幅 <= {t.max_token_cost_ratio:.2f}x（实测 {cost_ratio:.2f}x）",
            {"avg_baseline": base_cost, "avg_candidate": cand_cost, "ratio": cost_ratio},
            t.max_token_cost_ratio,
        )

        self._joint_interaction(inputs, items, measured)

    def _joint_interaction(self, inputs: GateInputs, items: dict[str, dict[str, Any]], measured: dict[str, Any]) -> None:
        """§5.4 CONFLICT_FAIL：四格联合证据参与判定，交互项越下限即阻断联合放行。

        三种缺证据的形态分开产出，好让前端与验收说得清"缺哪一格"：未接入迭代 7 运行是
        ``not_run``（不参与判定），证据版本/绑定不符是 ``blocked``（判定不接受旧结论），
        证据齐但交互项越界是 ``fail``（真实冲突）。
        """
        t = inputs.thresholds
        limit_pp = round(t.max_negative_interaction * 100.0, 4)
        item_id = "joint_interaction"
        tier = gate_item_tier(item_id)

        def emit(status: str, reason: str, value: Any) -> None:
            items[item_id] = {"id": item_id, "tier": tier, "status": status, "reason": reason, "measured": value, "threshold": limit_pp}

        joint = inputs.joint or {}
        if not joint:
            emit(
                "not_run",
                "未取得迭代 7 四格联合证据：本条不参与放行判定，需先由离线 runner 跑出配对报告",
                None,
            )
            return
        bound = dict(joint.get("bound_to") or {})
        block = dict(joint.get("measured") or {})
        interaction = block.get("interaction_pp")
        measured["joint_contract_version"] = bound.get("contract_version")
        measured["joint_interaction_pp"] = interaction
        measured["joint_reports"] = bound.get("reports")
        value = {
            "interaction_pp": interaction,
            "ontology_pp": block.get("ontology_pp"),
            "harness_pp": block.get("harness_pp"),
            "total_pp": block.get("total_pp"),
            "identity_residual_pp": block.get("identity_residual"),
            "contract_version": bound.get("contract_version"),
            "baseline": bound.get("baseline"),
            "gate_status": joint.get("status"),
        }
        problems: list[str] = list(inputs.joint_problems)
        if str(bound.get("contract_version") or "") != t.joint_contract_version:
            problems.append(
                f"联合证据契约 {bound.get('contract_version')} 与门控要求的 {t.joint_contract_version} 不符，判定不接受换绑证据",
            )
        if interaction is None:
            problems.append("联合证据缺交互项读数")
        if str(joint.get("status") or "") != "pass" or not joint.get("joint_release_allowed"):
            reasons = "；".join(str(reason) for reason in joint.get("reasons") or [])
            problems.append(f"counterfactual 判定未放行（{joint.get('status')}）" + (f"：{reasons}" if reasons else ""))
        if problems:
            emit("blocked", "联合证据绑定或结论不可用：" + "；".join(problems), value)
            return
        if float(interaction) < limit_pp:
            emit(
                "fail",
                f"本体×Harness 交互 {float(interaction):+.2f}pp 越下限 {limit_pp:+.2f}pp，联合发布判定为 CONFLICT_FAIL",
                value,
            )
            return
        emit(
            "pass",
            f"交互项 {float(interaction):+.2f}pp 未越下限 {limit_pp:+.2f}pp，恒等式残差 {block.get('identity_residual')}pp，联合证据绑定现役基线",
            value,
        )

    @staticmethod
    def _avg_cost(*reports: Mapping[str, Any] | None) -> float:
        rows = [row for report in reports if report for row in (report.get("items") or [])]
        if not rows:
            return 0.0
        return round(sum(float(row.get("token_cost") or 0) for row in rows) / len(rows), 4)

    @staticmethod
    def _paired_deltas(
        base: Mapping[str, Any] | None,
        cand: Mapping[str, Any] | None,
        *,
        clusters: Sequence[str] = (),
    ) -> list[float]:
        """按 (question_id, seed) 配对逐题通过率差；只统计声明的目标簇（若给出）。"""
        if base is None or cand is None:
            return []
        wanted = set(clusters)

        def keyed(report: Mapping[str, Any]) -> dict[tuple[str, int], float]:
            acc: dict[tuple[str, int], list[bool]] = {}
            for row in report.get("items") or []:
                if wanted and row.get("cluster") not in wanted:
                    continue
                acc.setdefault((str(row["question_id"]), int(row["seed"])), []).append(bool(row.get("passed")))
            return {
                key: 100.0 * sum(flags) / len(flags) if flags else 0.0
                for key, flags in acc.items()
            }

        base_map, cand_map = keyed(base), keyed(cand)
        return [cand_map[key] - base_map[key] for key in sorted(base_map.keys() & cand_map.keys())]

    # ------------------------------------------------------------------ #
    # 可证伪预测核对（§3.3 步骤三：下一轮直接核验预测是否成立）
    # ------------------------------------------------------------------ #
    def _verify_prediction(
        self, inputs: GateInputs, items: dict[str, dict[str, Any]], measured: dict[str, Any]
    ) -> list[dict[str, Any]]:
        t = inputs.thresholds
        prediction = inputs.candidate.get("prediction") or {}
        checks: list[dict[str, Any]] = []
        tolerance = t.stability_tolerance_pp
        # 实况复验落账后，域内不退化核对优先取**实测**值并标注来源；未复验的候选
        # 仍按声明核对，但来源如实标为 seeded-declaration。报告重算类核对（增益/延迟/
        # 成本）始终以配对报告为准，与同名门控条目同源，不被小样本实况覆盖。
        live = {
            str(row.get("key")): row
            for row in (inputs.live_replay or {}).get("prediction_checks") or []
            if str(row.get("key") or "").startswith("non_regression:")
        }

        def add(key: str, predicted: Any, got: Any, met: bool | None, *, derived: str) -> None:
            row = live.get(key)
            if row is not None:
                checks.append({
                    "key": key, "predicted": row.get("predicted", predicted),
                    "measured": row.get("measured"), "met": row.get("met"), "source": "live-replay",
                })
                return
            checks.append({"key": key, "predicted": predicted, "measured": got, "met": met, "source": derived})

        if prediction.get("predicted_delta_acc_pp") is not None and measured.get("target_gain_pp") is not None:
            predicted = float(prediction["predicted_delta_acc_pp"])
            got = float(measured["target_gain_pp"])
            add("target_delta_acc_pp", predicted, got, abs(got - predicted) <= max(tolerance, abs(predicted) * 0.5) and got > 0,
                derived="paired-reports")
        if prediction.get("predicted_delta_latency_pct") is not None and measured.get("p95_latency_ratio") is not None:
            predicted = float(prediction["predicted_delta_latency_pct"])
            got = round((float(measured["p95_latency_ratio"]) - 1.0) * 100.0, 2)
            # 延迟预测核对方向与量级：允许 ±(20% 相对带宽) 的偏差。
            band = max(5.0, abs(predicted) * 0.2)
            add("p95_latency_pct", predicted, got, abs(got - predicted) <= band if predicted < 0 else got <= abs(band),
                derived="paired-reports")
        if prediction.get("predicted_token_cost_ratio") is not None and measured.get("avg_token_cost_ratio") is not None:
            predicted = float(prediction["predicted_token_cost_ratio"])
            got = float(measured["avg_token_cost_ratio"])
            add("token_cost_ratio", predicted, got, got <= predicted + 0.02, derived="paired-reports")
        for domain in prediction.get("non_regression_domains") or []:
            per_domain = (inputs.candidate.get("non_regression_deltas") or {}).get(domain)
            add(
                f"non_regression:{domain}",
                ">= -1.0 pp",
                per_domain,
                None if per_domain is None else float(per_domain) >= -t.max_global_reg_drop,
                derived="seeded-declaration",
            )
        measured["prediction_checks"] = checks
        return checks

    def _finish(
        self, items: dict[str, dict[str, Any]], measured: dict[str, Any], checks: list[dict[str, Any]]
    ) -> GateOutcome:
        ordered = [items[item_id] for item_id in GATE_ITEM_IDS if item_id in items]
        hard = [row for row in ordered if row["tier"] == "quality" and row["status"] in ("fail", "blocked")]
        perf = [row for row in ordered if row["tier"] == "performance" and row["status"] in ("fail", "blocked")]
        reasons = [f"{'HARD_FAIL' if row['tier'] == 'quality' else 'PERF_FAIL'}: {row['reason']}" for row in hard + perf]
        # 实况复验把"域内不退化"预测证伪时一票否决：声明数字过不了真运行，门控必须翻负。
        refuted = [row for row in checks if row.get("source") == "live-replay" and row.get("met") is False]
        reasons.extend(f"LIVE_REFUTED: {row['key']} 实测 {row.get('measured')}" for row in refuted)
        status = "reject" if hard or perf or refuted else "pass"
        if status == "pass":
            reasons.append("ALL_GATES_PASSED")
        return GateOutcome(
            status=status,
            items=ordered,
            reasons=reasons,
            measured=measured,
            prediction_checks=checks,
            thresholds_version=measured.get("thresholds_version", self.t.thresholds_version),
        )


def thresholds_from_document(document: Mapping[str, Any]) -> GateThresholds:
    """版本化种子允许覆盖阈值，但字段名与 §5.4 骨架一一对应，缺省即取规格值。"""
    row = document.get("gate_thresholds") or {}
    defaults = GateThresholds()
    return GateThresholds(
        min_target_gain=float(row.get("min_target_gain", defaults.min_target_gain)),
        max_global_reg_drop=float(row.get("max_global_reg_drop", defaults.max_global_reg_drop)),
        max_holdout_drop=float(row.get("max_holdout_drop", defaults.max_holdout_drop)),
        max_p95_latency_ratio=float(row.get("max_p95_latency_ratio", defaults.max_p95_latency_ratio)),
        max_token_cost_ratio=float(row.get("max_token_cost_ratio", defaults.max_token_cost_ratio)),
        max_prompt_bloat_ratio=float(row.get("max_prompt_bloat_ratio", defaults.max_prompt_bloat_ratio)),
        max_negative_interaction=float(row.get("max_negative_interaction", defaults.max_negative_interaction)),
        joint_contract_version=str(row.get("joint_contract_version", defaults.joint_contract_version)),
        stability_tolerance_pp=float(row.get("stability_tolerance_pp", defaults.stability_tolerance_pp)),
        ci_sample_count=int(row.get("ci_sample_count", defaults.ci_sample_count)),
        leakage_patterns=tuple(row.get("leakage_patterns") or defaults.leakage_patterns),
        thresholds_version=str(row.get("thresholds_version", defaults.thresholds_version)),
    )


__all__ = [
    "DeterministicReleaseGate",
    "GateInputs",
    "GateOutcome",
    "REQUIRED_SETS",
    "REQUIRED_SIDES",
    "paired_bootstrap_ci",
    "thresholds_from_document",
]
