"""§3.3 步骤二：GEPA 遗传-帕累托多目标演化——按域非支配池、覆盖度采样与 System-Aware Merge。

候选池针对多个指标（任务正确率 Acc、P95 延迟 Lat、单任务 Token 成本 Cost）按
题目/业务域粒度维护**非支配集合**：两个候选在不同子集各自处于前沿时，按组件谱系
合并二者更优的模块生成子代。本模块只做数学与谱系校验，指标数据来自版本化种子的
配对复验报告——同一输入永远得到同一个池与同一个采样父代，重放可复现。
"""

from __future__ import annotations

import hashlib
import random
from typing import Any, Mapping, Sequence

# 三个目标的优化方向：准确率越大越好，P95 与成本越小越好。
METRIC_DIRECTIONS = {"accuracy_pct": 1, "p95_latency_ms": -1, "avg_token_cost": -1}


def _metrics(row: Mapping[str, Any]) -> dict[str, float]:
    return {key: float(row["metrics"][key]) for key in METRIC_DIRECTIONS}


def dominates(a: Mapping[str, Any], b: Mapping[str, Any]) -> bool:
    """a 支配 b：a 在全部三个目标上不劣于 b，且至少一个目标严格更优。"""
    ma, mb = _metrics(a), _metrics(b)
    at_least_one = False
    for key, sign in METRIC_DIRECTIONS.items():
        if sign * ma[key] < sign * mb[key]:
            return False
        if sign * ma[key] > sign * mb[key]:
            at_least_one = True
    return at_least_one


def pareto_front(pool: Sequence[Mapping[str, Any]]) -> list[str]:
    """池内非支配候选的 ID，按 candidate_id 稳定排序。"""
    front: list[str] = []
    for row in pool:
        others = [other for other in pool if other["candidate_id"] != row["candidate_id"]]
        if not any(dominates(other, row) for other in others):
            front.append(str(row["candidate_id"]))
    return sorted(front)


def pool_for_domain(reports_pool: Sequence[Mapping[str, Any]], domain: str) -> list[dict[str, Any]]:
    """按业务域取候选指标点；`by_domain` 缺失时回退整池（营销等域共用总指标）。"""
    rows: list[dict[str, Any]] = []
    for entry in reports_pool:
        metrics = (entry.get("by_domain") or {}).get(domain) or entry.get("metrics")
        if not metrics:
            continue
        rows.append({"candidate_id": entry["candidate_id"], "metrics": metrics, "coverage": entry.get("coverage", {})})
    return rows


def build_pareto_evidence(
    pool: Sequence[Mapping[str, Any]],
    domains: Sequence[str],
    *,
    self_id: str,
    parents: Sequence[str] = (),
    lineage: Mapping[str, Any] | None = None,
    seed: int,
) -> dict[str, Any]:
    """多目标前沿 + 覆盖度加权采样父代，产出版本化 Pareto 证据块。

    采样只在**前沿之外仍有支配优势**的域内进行：按候选在该域的题目覆盖度加权，
    随机源由 (seed, self_id) 稳定派生——重跑同一个种子必然抽到同一个父代，
    验收可以逐字段复算（falsifiable, not flaky）。
    """
    domains_view: dict[str, list[dict[str, Any]]] = {}
    front_members: set[str] = set()
    for domain in domains:
        rows = pool_for_domain(pool, domain)
        if not rows:
            continue
        front = set(pareto_front(rows))
        front_members |= front
        domains_view[domain] = [
            {
                "candidate_id": str(row["candidate_id"]),
                "metrics": {key: round(float(value), 4) for key, value in row["metrics"].items()},
                "non_dominated": row["candidate_id"] in front,
                "is_parent": row["candidate_id"] in set(parents),
            }
            for row in sorted(rows, key=lambda item: str(item["candidate_id"]))
        ]
    candidates = sorted(front_members)
    weights = []
    for member in candidates:
        entry = next((row for row in pool if row["candidate_id"] == member), {})
        coverage = entry.get("coverage") or {}
        weights.append(max(1, int(coverage.get("items", 1))))
    sampled: str | None = None
    if candidates:
        rng = random.Random(int.from_bytes(hashlib.sha256(f"{seed}:{self_id}".encode()).digest()[:8], "big"))
        sampled = rng.choices(candidates, weights=weights, k=1)[0]
    return {
        "pool_size": len(pool),
        "domains": domains_view,
        "lineage": dict(lineage or {}),
        "sampled_parent_id": sampled,
        "metrics_status": "seeded-paired-evidence",
    }


def validate_merge(lineage: Mapping[str, Any], pool_ids: Sequence[str], components: Mapping[str, str]) -> list[str]:
    """System-Aware Merge 的谱系校验：合并必须声明 parents 与逐组件来源，来源必须在池内。"""
    errors: list[str] = []
    parents = list(lineage.get("parents") or [])
    if not parents:
        errors.append("merged 候选缺少 parents 谱系")
    unknown = sorted(set(parents) - set(pool_ids))
    if unknown:
        errors.append(f"parents 不在候选池内: {unknown}")
    merged_by = lineage.get("merged_by_component") or {}
    for component, source in merged_by.items():
        if component not in components:
            errors.append(f"merged_by_component 声明了未知组件 {component!r}")
        if source not in parents:
            errors.append(f"组件 {component} 的来源 {source!r} 不是声明的父代")
    return errors


__all__ = ["METRIC_DIRECTIONS", "build_pareto_evidence", "dominates", "pareto_front", "pool_for_domain", "validate_merge"]
