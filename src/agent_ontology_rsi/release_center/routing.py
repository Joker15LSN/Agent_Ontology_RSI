"""服务端灰度路由：一次运行的发布归属在**流开始时**解析一次，之后不再重读。

选择规则只有服务端知道：题目必须在候选发布登记的 ``canary_questions`` 灰度题集内，
命中概率即该发布的 ``weight_percent``（100% 时判定收敛为确定命中，供验收复现）。
未命中/无灰度发布/账本不可达一律返回 ``None`` = 走既有 D01 在线锚点，非灰度场景的
入口与行为完全不变；已经开始的会话持有的 ``release`` 字典随流传递，权重后续被
放量或回退都不会让进行中的 run 漂移——锚点与资产在 start 时就固定了。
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


def route_release(ledger: Any, question_id: str, *, rng: random.Random | None = None) -> dict[str, Any] | None:
    """组合入口：账本读失败绝不拖垮在线运行——静默降级到既有发布锚点。"""
    try:
        rows = ledger.rows()
    except Exception:
        return None
    hit = pick_canary(rows, question_id, rng=rng)
    return dict(hit) if hit is not None else None


__all__ = ["pick_canary", "route_release"]
