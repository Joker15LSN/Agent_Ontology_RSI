"""服务端灰度路由：一次运行的发布归属在**流开始时**解析一次，之后不再重读。

选择规则只有服务端知道：题目必须在候选发布登记的 ``canary_questions`` 灰度题集内，
命中概率即该发布的 ``weight_percent``（100% 时判定收敛为确定命中，供验收复现）。
灰度桶未命中时补一层**生效全量**判定：题集登记在某发布名下、该发布已晋升为当前
稳定发布、且其锚点组与题面登记的发布包不同——就整组换绑到稳定发布，晋升后不再
静默服务退役基线。不在任何灰度题集里的题目、或稳定锚点与登记锚点本就一致的题目
一律返回 ``None`` = 走既有 D01 在线锚点，非灰度场景的入口与行为完全不变；
已经开始的会话持有的 ``release`` 字典随流传递，权重后续被放量或回退都不会让进行中的
run 漂移——锚点与资产在 start 时就固定了。
"""

from __future__ import annotations

import random
from typing import Any, Mapping, Sequence


def pick_canary(
    releases: Sequence[Mapping[str, Any]],
    question_id: str,
    *,
    rng: random.Random | None = None,
) -> Mapping[str, Any] | None:
    """纯函数版路由：给定发布行与题目，返回命中的候选发布或 None。"""
    candidates = [
        row
        for row in releases
        if str(row.get("status") or "") == "canary"
        and int(row.get("weight_percent") or 0) > 0
        and question_id in (row.get("canary_questions") or [])
    ]
    if not candidates:
        return None
    draw = (rng or random).random() * 100.0
    bucket = 0.0
    for row in sorted(candidates, key=lambda item: str(item.get("id"))):
        bucket += float(row["weight_percent"])
        if draw < bucket:
            return row
    return None


def pick_effective_stable(
    releases: Sequence[Mapping[str, Any]],
    question_id: str,
    *,
    serving_bundle: str | None,
) -> Mapping[str, Any] | None:
    """灰度题在发布晋升后的生效全量：只有稳定发布自己的锚点组与登记锚点不同才换绑。

    ``serving_bundle`` 是题目登记的发布包（``QuestionRow.bundle_id``）——相等即锚点
    本就同源，返回 None 走既有路径，保证 D01–D05 的信封逐字节不变。
    """
    stable = next((row for row in releases if str(row.get("status") or "") == "stable"), None)
    if stable is None or question_id not in (stable.get("canary_questions") or []):
        return None
    bundle = str((stable.get("anchors") or {}).get("release_bundle_id") or stable.get("id") or "")
    if serving_bundle is not None and bundle == serving_bundle:
        return None
    return stable


def route_release(
    ledger: Any,
    question_id: str,
    *,
    rng: random.Random | None = None,
    serving_bundle: str | None = None,
) -> dict[str, Any] | None:
    """组合入口：账本读失败绝不拖垮在线运行——静默降级到既有发布锚点。"""
    try:
        rows = ledger.rows()
    except Exception:
        return None
    hit = pick_canary(rows, question_id, rng=rng)
    if hit is not None:
        return dict(hit)
    effective = pick_effective_stable(rows, question_id, serving_bundle=serving_bundle)
    return dict(effective) if effective is not None else None


__all__ = ["pick_canary", "pick_effective_stable", "route_release"]
