"""§5.4/§5.5 的联合发布证据：把一次四格评测绑定到**当前活跃基线 + 报告内容 + 实际快照内容**。

这里刻意不放任何"页面可算"的中间量：本模块只产出一份可被 :mod:`evolution_center.gate` 与
版本中心共同消费的证据块，并在读取侧再核一遍绑定是否仍然成立。三类失效都必须被检出——

1. **缺失报告**：四格少一格（或某格报告行没落账）→ 联合判定不成立；
2. **换绑报告**：同 ``report_id`` 的内容被替换 → :func:`~release_center.evidence.report_digest`
   对不上，D06 的「同 ID 改任何被绑定字段都会得到不同摘要」在这里复用；
3. **陈旧基线**：A/B 格（H0 侧）绑定的 ``harness_version`` 不是判定时刻仍在服务的稳定发布 →
   与 D06 的 ``_report_currency`` 同一口径拒绝，绿光不能建立在已退役的基线上；
4. **快照内容漂移**：绑定时记录的冻结投影内容指纹与当前实际内容不符 → 配对证据不可混用。

候选亲本（离线搜索用的父代读数）随证据块一起投影，但带 ``usage="offline_search_only"``：
发布比较只认 A 格（活跃基线侧），父本读数不得写成放行理由（§5.5）。
"""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from .contracts import CI_UNIT, EFFECT_KEYS, IDENTITY_TOLERANCE, InvalidMatrix

JOINT_CONTRACT_VERSION = "joint-evidence-v1"
# 联合证据里报告行的归属：与 matrix.cell_report 的 candidate_id 命名一致。
JOINT_REPORT_CANDIDATES = {"A": "CF-A", "B": "CF-B", "C": "CF-C", "D": "CF-D"}


def _digest(report: Mapping[str, Any]) -> str:
    from ..release_center.evidence import report_digest

    return report_digest(report)


def _anchors(report: Mapping[str, Any]) -> dict[str, Any]:
    return {key: str(report.get(key) or "") for key in ("snapshot_version", "dataset_version", "model_version", "harness_version")}


def parent_metrics_from_matrix(reports: Mapping[str, Mapping[str, Any]]) -> dict[str, Any]:
    """离线搜索侧的父本读数：O 轴单改（B 格）与 H 轴单改（C 格）各自的通过率。

    这是**搜索面**数据，不是发布比较面：发布比较只看 A（活跃基线）与 D（联合后）。
    """
    cells = {
        cell: {
            "pass_rate": float((reports.get(cell) or {}).get("aggregate", {}).get("pass_rate") or 0.0),
            "report_id": str((reports.get(cell) or {}).get("id") or ""),
        }
        for cell in ("B", "C")
        if reports.get(cell)
    }
    return {
        "usage": "offline_search_only",
        "cells": cells,
        "note": "候选亲本只用于离线搜索与排序，不参与联合发布判定（§5.5）",
    }


def stable_baseline(releases: Sequence[Mapping[str, Any]]) -> dict[str, Any] | None:
    """判定时刻的活跃稳定发布：联合证据只绑这一行，灰度/被门控的发布不算基线。

    取的是发布账本而不是案例声明——「当前活跃」是运行时事实，写进版本化素材就会在
    晋升后仍然自证一致（:func:`verify_joint_evidence` 正是靠这个差值检出过期绑定）。
    """
    stable = next((row for row in releases if str(row.get("status") or "") == "stable"), None)
    if stable is None:
        return None
    anchors = dict(stable.get("anchors") or {})
    return {
        "release_id": str(stable.get("id") or ""),
        "harness_version": str(anchors.get("harness_version") or stable.get("harness_version") or ""),
        "release_bundle_id": str(anchors.get("release_bundle_id") or stable.get("id") or ""),
        # 基线轴要绑的是**整棵资产树**，不只是一个版本号：缺这两项就装不出稳定发布的策略文档，
        # 反事实四格便无从对齐"线上正在服务的那一份"。取数在此，报错也在 matrix 的绑定处。
        "assets_dir": str(stable.get("assets_dir") or ""),
        "assets_version": str(stable.get("assets_version") or ""),
        "tool_registry_version": str(anchors.get("tool_registry_version") or ""),
    }


def build_joint_evidence(
    *,
    case: Mapping[str, Any],
    run_id: str,
    reports: Mapping[str, Mapping[str, Any]],
    effects: Mapping[str, float],
    identity: Mapping[str, Any],
    confidence_intervals: Mapping[str, Mapping[str, float]],
    active_baseline: Mapping[str, Any] | None,
    snapshot_content: Mapping[str, Any] | None,
    thresholds: Mapping[str, Any],
) -> dict[str, Any]:
    """出一份联合发布证据块（不做判定；判定见 :func:`joint_verdict`）。"""
    missing = [cell for cell in ("A", "B", "C", "D") if not reports.get(cell)]
    if missing:
        raise InvalidMatrix(f"联合证据不齐：缺 {'/'.join(missing)} 格报告")
    cells = {
        cell: {
            "report_id": str(reports[cell]["id"]),
            "candidate_id": str(reports[cell].get("candidate_id") or JOINT_REPORT_CANDIDATES[cell]),
            "digest": _digest(reports[cell]),
            "anchors": _anchors(reports[cell]),
            "pass_rate": float((reports[cell].get("aggregate") or {}).get("pass_rate") or 0.0),
            "sample_count": int((reports[cell].get("aggregate") or {}).get("item_count") or 0),
            "seeds": list(reports[cell].get("seeds") or []),
            "eval_batch_id": str(reports[cell].get("eval_batch_id") or ""),
        }
        for cell in ("A", "B", "C", "D")
    }
    baseline = dict(active_baseline or {}) or None
    return {
        "contract_version": JOINT_CONTRACT_VERSION,
        "run_id": run_id,
        "case_id": str(case.get("id") or ""),
        "preset_kind": str(case.get("preset_kind") or ""),
        "baseline": baseline,
        "cells": cells,
        "snapshot": dict(snapshot_content or {}) or None,
        "effects": {key: float(effects[key]) for key in EFFECT_KEYS if key in effects},
        "identity_residual": float(identity.get("residual_pp") or 0.0),
        "confidence_intervals": {
            key: {"low_pp": row.get("low_pp"), "high_pp": row.get("high_pp"), "unit": CI_UNIT}
            for key, row in confidence_intervals.items()
        },
        "thresholds_version": str(thresholds.get("thresholds_version") or ""),
        "interaction_limit_pp": round(float(thresholds.get("max_negative_interaction", -0.02)) * 100.0, 4),
        "parent_metrics": parent_metrics_from_matrix(reports),
    }


def joint_verdict(evidence: Mapping[str, Any], problems: Sequence[str]) -> dict[str, Any]:
    """证据块 + 复核问题清单 → 服务端联合结论（页面不得自行推断）。"""
    effects = dict(evidence.get("effects") or {})
    interaction = float(effects.get("interaction_pp") or 0.0)
    limit = float(evidence.get("interaction_limit_pp") or 0.0)
    reasons = [str(item) for item in problems]
    if problems:
        status, allowed = "blocked", False
        reasons.append("联合证据复核未通过，判定不出具放行结论")
    elif interaction < limit:
        status, allowed = "blocked", False
        reasons.append(
            f"交互项 {interaction:+.2f} pp 低于下限 {limit:+.2f} pp：本体与 Harness 的收益不可相加宣称，联合发布被阻断",
        )
    elif abs(float(evidence.get("identity_residual") or 0.0)) > IDENTITY_TOLERANCE:
        status, allowed = "blocked", False
        reasons.append(f"分解恒等式残差 {evidence.get('identity_residual')} 非零，四格统计不自洽")
    else:
        status, allowed = "pass", True
        reasons.append(
            f"交互项 {interaction:+.2f} pp 未越下限，Δ_total = Δ_O + Δ_H + Δ_OH 成立，联合发布可比证据成立",
        )
    return {
        "status": status,
        "joint_release_allowed": allowed,
        "reasons": reasons,
        "interaction_pp": interaction,
        "interaction_limit_pp": limit,
    }


def verify_joint_evidence(
    evidence: Mapping[str, Any],
    *,
    reports: Mapping[str, Mapping[str, Any]],
    active_baseline: Mapping[str, Any] | None,
    snapshot_content: Mapping[str, Any] | None,
) -> list[str]:
    """读取侧复核：返回问题清单（空清单即绑定仍然成立）。"""
    problems: list[str] = []
    if str(evidence.get("contract_version") or "") != JOINT_CONTRACT_VERSION:
        problems.append(f"联合证据契约版本不符: {evidence.get('contract_version')}")
    bound = evidence.get("cells") or {}
    for cell in ("A", "B", "C", "D"):
        row = dict(bound.get(cell) or {})
        current = reports.get(cell)
        if not row:
            problems.append(f"联合证据缺 {cell} 格绑定")
            continue
        if current is None:
            problems.append(f"{cell} 格报告缺失，联合判定不可复算")
            continue
        if str(current.get("id")) != str(row.get("report_id")):
            problems.append(f"{cell} 格报告换绑：绑定 {row.get('report_id')}，账本现值 {current.get('id')}")
            continue
        if _digest(current) != str(row.get("digest")):
            problems.append(f"{cell} 格报告内容与绑定时不一致（同 ID 被改写）")
        if _anchors(current) != dict(row.get("anchors") or {}):
            problems.append(f"{cell} 格报告锚点与绑定时不一致")

    baseline = dict(evidence.get("baseline") or {})
    live = dict(active_baseline or {})
    if not baseline or not live:
        problems.append("缺当前活跃稳定发布，联合判定退回基线不明")
    elif str(live.get("harness_version")) != str(baseline.get("harness_version")) or str(live.get("release_id")) != str(baseline.get("release_id")):
        problems.append(
            f"绑定的活跃基线 {baseline.get('release_id')}/{baseline.get('harness_version')} 已被 "
            f"{live.get('release_id')}/{live.get('harness_version')} 取代，需按现役发布重跑四格",
        )
    else:
        # H0 侧（A/B）必须真的跑在现役发布上，否则「基线」只是名义上的。
        for cell in ("A", "B"):
            anchor = str(((bound.get(cell) or {}).get("anchors") or {}).get("harness_version") or "")
            if anchor and anchor != str(live.get("harness_version")):
                problems.append(f"{cell} 格跑在 {anchor}，不是当前活跃基线 {live.get('harness_version')}")

    bound_snapshot = dict(evidence.get("snapshot") or {})
    current_snapshot = dict(snapshot_content or {})
    if not bound_snapshot:
        problems.append("联合证据未绑定快照内容")
    elif current_snapshot and bound_snapshot.get("content_digest") != current_snapshot.get("content_digest"):
        problems.append("冻结投影内容与绑定时不一致，配对证据不可混用")
    elif current_snapshot and str(bound_snapshot.get("data_snapshot")) != str(current_snapshot.get("data_snapshot")):
        problems.append(f"快照标识漂移: {bound_snapshot.get('data_snapshot')} → {current_snapshot.get('data_snapshot')}")

    aligned = {
        str(((bound.get(cell) or {}).get("anchors") or {}).get(key) or "")
        for cell in ("A", "B", "C", "D")
        for key in ("snapshot_version", "dataset_version", "model_version")
    }
    if "" in aligned or len(aligned) > 3:
        problems.append(f"四格的快照/题库/模型锚点不唯一: {sorted(aligned)}")
    return problems


def snapshot_content_digest(store: Any, data_snapshot: str) -> dict[str, Any]:
    """实际快照内容：优先读 D06 的 ``frozen.snapshot_manifest`` 登记，其次退回种子内容指纹。

    返回 {data_snapshot, content_digest, row_count, source}；``source`` 让调用方知道这份指纹
    来自库内登记还是内存种子派生——两者都能检出换绑，但不能互相冒充。
    """
    import hashlib

    reader = getattr(store, "snapshot_manifest", None)
    rows = [dict(row) for row in reader(data_snapshot)] if callable(reader) else []
    if rows:
        joined = "|".join(f"{row['table_name']}:{row['content_digest']}:{row['row_count']}" for row in rows)
        return {
            "data_snapshot": data_snapshot,
            "content_digest": hashlib.md5(joined.encode()).hexdigest(),
            "row_count": int(sum(int(row["row_count"]) for row in rows)),
            "tables": [str(row["table_name"]) for row in rows],
            "source": "frozen.snapshot_manifest",
        }
    row_reader = getattr(store, "_rows", None)
    if callable(row_reader):
        tables = {"contracts": list(row_reader("contracts")), "headcount_facts": list(row_reader("headcount_facts"))}
        payload = json_dumps(tables)
        return {
            "data_snapshot": data_snapshot,
            "content_digest": hashlib.md5(payload.encode()).hexdigest(),
            "row_count": sum(len(value) for value in tables.values()),
            "tables": sorted(tables),
            "source": "seed-document",
        }
    return {"data_snapshot": data_snapshot, "content_digest": "", "row_count": 0, "tables": [], "source": "unavailable"}


def json_dumps(payload: Any) -> str:
    import json

    return json.dumps(payload, sort_keys=True, ensure_ascii=False, default=str, separators=(",", ":"))


__all__ = [
    "JOINT_CONTRACT_VERSION",
    "build_joint_evidence",
    "joint_verdict",
    "json_dumps",
    "parent_metrics_from_matrix",
    "snapshot_content_digest",
    "stable_baseline",
    "verify_joint_evidence",
]
