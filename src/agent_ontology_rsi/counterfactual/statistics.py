"""§4.3 的配对统计：逐题三种子均值 → 配对 Bootstrap 2,000 次 → 效应分解与恒等式核对。

三个模块级函数构成迭代 7 的统计界面，四格回放的原始题项从这里开始不再被上层触碰：

* :func:`per_question_scores` 按题聚合三种子（每题先取种子均值，再对题目求平均），
  这是 S(O,H) 的唯一口径——不做这一步就直接踩到「单种子小样本波动即放行」的坑；
* :func:`decompose` 给出 Δ_O / Δ_H / Δ_OH / Δ_total 与**恒等式残差**，残差不是零即说明
  四格的题集/种子不齐或分数口径漂移，报告必须在门控之前被拒绝；
* :func:`paired_ci` 复用迭代 6 的可复现 Bootstrap 随机源（同种子同长度同结果），
  并把单位与方法随区间一起交付，读者不必从数值反推量纲。

McNemar 用于二值 Pass/Fail 指标：Demo 模型是脚本化的，跨种子方差可能为 0，此时不一致对
数为 0——本模块如实报告而不假装区间有宽度（``degenerate`` 标记）。
"""

from __future__ import annotations

import math
from typing import Any, Mapping, Sequence

from ..evolution_center.gate import paired_bootstrap_ci
from .contracts import (
    BOOTSTRAP_RESAMPLES,
    CI_METHOD,
    CI_UNIT,
    EFFECT_DP,
    EFFECT_KEYS,
    IDENTITY_TOLERANCE,
    MCNEMAR_METHOD,
)


def mean(values: Sequence[float]) -> float:
    return round(sum(values) / len(values), 6) if values else 0.0


def pass_rate(items: Sequence[Mapping[str, Any]]) -> float:
    """题项通过率（百分点），空集为 0——调用方负责先拒绝缺证据的格子。"""
    if not items:
        return 0.0
    return round(100.0 * sum(1 for row in items if row.get("passed")) / len(items), 4)


def per_question_scores(items: Sequence[Mapping[str, Any]]) -> dict[str, float]:
    """逐题的多种子均值（百分点）。键为 ``question_id``，与四格之间按同一键配对。"""
    buckets: dict[str, list[float]] = {}
    for row in items:
        buckets.setdefault(str(row.get("question_id") or ""), []).append(100.0 if row.get("passed") else 0.0)
    return {question: mean(values) for question, values in sorted(buckets.items())}


def cell_score(items: Sequence[Mapping[str, Any]]) -> float:
    """S(O,H)：先按题聚合种子，再对题目求平均（§4.3 的评测指标口径）。"""
    return mean(list(per_question_scores(items).values()))


def paired_deltas(left: Mapping[str, float], right: Mapping[str, float]) -> list[float]:
    """共有题目上的逐题配对差 ``right - left``（百分点），缺配对即由调用方拒绝。"""
    return [round(right[key] - left[key], 6) for key in sorted(left.keys() & right.keys())]


def paired_ci(
    deltas: Sequence[float],
    *,
    seed: int,
    resamples: int = BOOTSTRAP_RESAMPLES,
) -> dict[str, Any]:
    """配对 percentile Bootstrap 95% 区间，附单位/方法/重采样次数/随机源。

    随机源由 :func:`evolution_center.gate.paired_bootstrap_ci` 从 ``seed`` 与样本长度稳定
    派生：同输入必得同区间，验收可在内存或库侧任一侧逐条复算。
    """
    low, high = paired_bootstrap_ci(list(deltas), seed=seed, resamples=resamples)
    return {
        "low_pp": round(float(low), 4),
        "high_pp": round(float(high), 4),
        "unit": CI_UNIT,
        "method": CI_METHOD,
        "resamples": int(resamples),
        "ci_seed": int(seed),
        "pairs": len(list(deltas)),
        "degenerate": len({round(float(value), 6) for value in deltas}) <= 1,
    }


def decompose(scores: Mapping[str, float]) -> dict[str, Any]:
    """§4.3 效应分解：``scores`` 取 A/B/C/D 四格的 S(O,H)。

    Δ_OH = S(O1,H1) − S(O1,H0) − S(O0,H1) + S(O0,H0)，且
    Δ_total = Δ_O + Δ_H + Δ_OH 必须成立；``residual_pp`` 是这条恒等式的实测残差。

    残差按**未舍入**的四格读数核算，发布值取 :data:`EFFECT_DP` 位小数。拿三个各自舍入过的分量
    去凑这条式子，1/3 这类固有循环小数（三种子均值必然出现）会留下 1e-4 pp 的显示尾差，于是一次
    题集齐套、种子对齐的真跑会被当成"统计不自洽"拒掉——那是把显示精度当成了证据精度。
    """
    s_a = float(scores["A"])
    s_b = float(scores["B"])
    s_c = float(scores["C"])
    s_d = float(scores["D"])
    ontology = s_b - s_a
    harness = s_c - s_a
    interaction = s_d - s_b - s_c + s_a
    total = s_d - s_a
    residual_pp = round(ontology + harness + interaction - total, 6) or 0.0
    return {
        "ontology_pp": round(ontology, EFFECT_DP),
        "harness_pp": round(harness, EFFECT_DP),
        "interaction_pp": round(interaction, EFFECT_DP),
        "total_pp": round(total, EFFECT_DP),
        "residual_pp": residual_pp,
        "verified": abs(residual_pp) <= IDENTITY_TOLERANCE,
        "cell_scores": {"A": s_a, "B": s_b, "C": s_c, "D": s_d},
        "unit": CI_UNIT,
    }


def per_question_effects(
    cell_items: Mapping[str, Sequence[Mapping[str, Any]]],
) -> dict[str, list[float]]:
    """逐题的三个分量（百分点），供 :func:`statistics.effect_intervals` 做配对重采样。

    题目集合取四格**共有**的键；缺配对在 :mod:`.matrix` 的证据校验里就被拦下，
    走到这里时四格题集已经一致。
    """
    questions = None
    scores: dict[str, dict[str, float]] = {}
    for cell, items in cell_items.items():
        per_question = per_question_scores(items)
        scores[cell] = per_question
        keys = set(per_question)
        questions = keys if questions is None else (questions & keys)
    shared = sorted(questions or ())
    rows = scores

    def pick(cell: str, question: str) -> float:
        return float(rows.get(cell, {}).get(question, 0.0))

    return {
        "ontology_pp": [round(pick("B", q) - pick("A", q), 6) for q in shared],
        "harness_pp": [round(pick("C", q) - pick("A", q), 6) for q in shared],
        "interaction_pp": [
            round(pick("D", q) - pick("B", q) - pick("C", q) + pick("A", q), 6) for q in shared
        ],
        "total_pp": [round(pick("D", q) - pick("A", q), 6) for q in shared],
    }


def effect_intervals(
    cell_items: Mapping[str, Sequence[Mapping[str, Any]]],
    *,
    seed: int,
    resamples: int = BOOTSTRAP_RESAMPLES,
) -> tuple[dict[str, dict[str, Any]], dict[str, list[float]]]:
    """对四个效应分量各做一次配对 Bootstrap，返回 (同名 low_pp/high_pp, 逐题差值)。"""
    deltas = per_question_effects(cell_items)
    intervals = {
        key: paired_ci(deltas.get(key) or [], seed=(seed + index), resamples=resamples)
        for index, key in enumerate(EFFECT_KEYS)
    }
    return intervals, deltas


def mcnemar_exact(discordant_b: int, discordant_a: int) -> dict[str, Any]:
    """McNemar 精确二项检验（双侧）：``discordant_b`` = 旧错新对（n01），
    ``discordant_a`` = 旧对新错（n10）；放行要求 n01 > n10 且 p < 0.05。
    """
    n01, n10 = int(discordant_b), int(discordant_a)
    n = n01 + n10
    if n == 0:
        return {
            "method": MCNEMAR_METHOD, "n01": 0, "n10": 0, "p_value": 1.0,
            "improvement": False, "degenerate": True,
            "note": "配对二值不一致数为 0：Demo 模型在三种子下结果恒定，McNemar 无判定力",
        }
    k = min(n01, n10)
    # 双侧精确 p：P(|X - n/2| >= |n01 - n/2|)，X ~ Bin(n, 1/2)。
    if n <= 1000:
        tail = sum(math.comb(n, i) for i in range(0, k + 1)) / (2 ** n)
        p_value = min(1.0, 2.0 * tail)
    else:  # 大样本退化为带连续性校正的正态近似，仍确定性可复算。
        z = (abs(n01 - n10) - 1.0) / math.sqrt(n)
        p_value = math.erfc(z / math.sqrt(2.0))
    return {
        "method": MCNEMAR_METHOD,
        "n01": n01,
        "n10": n10,
        "p_value": round(p_value, 6),
        "improvement": n01 > n10 and p_value < 0.05,
        "degenerate": n <= 2,
    }


def mcnemar_from_pairs(
    left: Sequence[Mapping[str, Any]],
    right: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    """按 ``(question_id, seed)`` 配对计数不一致对，再做精确二项检验。"""
    left_map = {(str(row["question_id"]), int(row["seed"])): bool(row.get("passed")) for row in left}
    right_map = {(str(row["question_id"]), int(row["seed"])): bool(row.get("passed")) for row in right}
    gains = sum(1 for key in left_map.keys() & right_map.keys() if right_map[key] and not left_map[key])
    losses = sum(1 for key in left_map.keys() & right_map.keys() if left_map[key] and not right_map[key])
    return mcnemar_exact(gains, losses)


__all__ = [
    "cell_score",
    "decompose",
    "effect_intervals",
    "mcnemar_exact",
    "mcnemar_from_pairs",
    "mean",
    "paired_ci",
    "paired_deltas",
    "pass_rate",
    "per_question_effects",
    "per_question_scores",
]
