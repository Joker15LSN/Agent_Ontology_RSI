"""离线执行链：领取一次运行 → 真跑四格 → 七层归因 → Oracle 探针 → 联合证据 → 落账。

这是迭代 7 唯一的评测写入口。它**不接受**调用方给出的标准答案、Oracle 指令、阈值或门控结果：
案例只从 :mod:`.ledger` 的版本化种子读，判定只从 :func:`matrix.judge_question` 的独立重算出，
门控结论只由 :func:`joint.joint_verdict` 依据实测交互项给出。三条失效路径都落账但不产出矩阵：

* 案例结构不齐 / 四格证据不对齐 → ``blocked`` + 原因（缺配对、截断、重复键、锚点漂移）；
* 单格装配失败（资产树缺失、快照未冻结）→ ``blocked``，不留半张矩阵；
* 运行期异常 → ``failed`` + 可定位摘要。

心跳在每格结束时打点（:meth:`ledger.heartbeat`），执行者中途失联由 ``abandon_stale`` 回收；
持久化调度与重试预算属迭代 8，这里只提供受控的一次性 / 队列领取入口。
"""

from __future__ import annotations

import socket
from typing import Any, Callable, Mapping

from ..evolution_center.contracts import GateThresholds
from .contracts import (
    CONFLICT_BLOCK_PP,
    InvalidMatrix,
    RunConflict,
    projection_for,
)
from .diagnosis import attach_confidence, diagnose_cells, run_oracle_probes
from .joint import build_joint_evidence, joint_verdict, snapshot_content_digest, verify_joint_evidence
from .ledger import public_row
from .matrix import run_identity, run_matrix


def _failures(error: Exception) -> list[dict[str, Any]]:
    return [{"id": type(error).__name__, "detail": str(error)[:400]}]


async def execute_run(
    settings: Any,
    ledger: Any,
    run_row: Mapping[str, Any],
    *,
    store: Any,
    active_baseline: Mapping[str, Any] | None = None,
    thresholds: GateThresholds | None = None,
    progress: Callable[[str], None] | None = None,
) -> dict[str, Any]:
    """执行一条已受理（queued/running）的运行并落账，返回落账后的行。"""
    run_id = str(run_row["id"])
    case_id = str(run_row.get("case_id") or "")
    case = ledger.case(case_id)
    if str(run_row.get("status") or "queued") != "running":
        run_row = ledger.transition(run_id, "running", worker=socket.gethostname())
    statistics = ledger.statistics_for(case_id)
    seeds = [int(seed) for seed in statistics.get("seeds") or []]
    authority = ledger.authority_for(case_id)
    limits = thresholds or GateThresholds()
    snapshot = str((case.get("snapshot") or {}).get("data_snapshot") or "")
    try:
        evidence = await run_matrix(
            settings,
            case,
            store=store,
            seeds=seeds,
            identity=run_identity(settings),
            active_baseline=active_baseline,
            on_cell=lambda cell, block: _on_cell(ledger, run_id, case, cell, block, progress=progress),
        )
    except (InvalidMatrix, RunConflict, LookupError, ValueError) as error:
        return ledger.transition(
            run_id,
            "blocked",
            error=str(error)[:400],
            failures=_failures(error),
            notes=[f"四格证据未对齐，本轮拒绝出具矩阵：{type(error).__name__}"],
        )
    except Exception as error:  # 装配/内核异常也要留痕，而不是把运行永远挂在 running
        return ledger.transition(
            run_id,
            "failed",
            error=f"{type(error).__name__}: {error}"[:400],
            failures=_failures(error),
        )

    reports = dict(evidence["reports"])
    for cell, report in reports.items():
        ledger.record_cell_report(run_id, report)

    diagnosis, tags = diagnose_cells(case, evidence, authority=authority)
    probes = await run_oracle_probes(
        settings,
        case,
        evidence,
        store=store,
        identity=run_identity(settings),
        seeds=seeds,
        live_baseline=active_baseline,
    )
    if progress is not None:
        progress("probes")
    diagnosis = attach_confidence(
        diagnosis,
        probes,
        conflict_pp=float(evidence["effects"].get("interaction_pp") or 0.0),
        tags=tags,
    )
    diagnosis["start_version"] = dict(evidence.get("start_version") or {})

    content = snapshot_content_digest(store, snapshot)
    joint = build_joint_evidence(
        case=case,
        run_id=run_id,
        reports=reports,
        effects=evidence["effects"],
        identity=evidence["identity"],
        confidence_intervals=evidence["confidence_intervals"],
        active_baseline=active_baseline,
        snapshot_content=content,
        thresholds={
            "thresholds_version": limits.thresholds_version,
            "max_negative_interaction": limits.max_negative_interaction,
        },
    )
    problems = verify_joint_evidence(
        joint,
        reports=reports,
        active_baseline=active_baseline,
        snapshot_content=content,
    )
    verdict = joint_verdict(joint, problems)
    gate = {
        "status": verdict["status"],
        "joint_release_allowed": verdict["joint_release_allowed"],
        "reasons": verdict["reasons"],
        "thresholds_version": limits.thresholds_version,
        "conflict_block_pp": round(limits.max_negative_interaction * 100.0, 4) or CONFLICT_BLOCK_PP,
        "measured": {
            "ontology_pp": evidence["effects"]["ontology_pp"],
            "harness_pp": evidence["effects"]["harness_pp"],
            "interaction_pp": evidence["effects"]["interaction_pp"],
            "total_pp": evidence["effects"]["total_pp"],
            "identity_residual": evidence["identity"]["residual_pp"],
            "identity_verified": bool(evidence["identity"].get("verified")),
            "mcnemar_p_value": (evidence.get("mcnemar") or {}).get("p_value"),
            "attribution_accuracy": diagnosis.get("attribution_accuracy"),
            "ci_unit": (evidence.get("ci_method") or {}).get("ontology_pp", {}).get("unit"),
        },
        "bound_to": {
            "contract_version": joint["contract_version"],
            "baseline": joint.get("baseline"),
            "snapshot": joint.get("snapshot"),
            "reports": {cell: row["digest"] for cell, row in joint["cells"].items()},
            "eval_batch_id": evidence.get("eval_batch_id"),
        },
    }

    row = {
        "id": run_id,
        "case_id": case_id,
        "preset_kind": str(case.get("preset_kind") or ""),
        "domains": list(case.get("domains") or []),
        "status": "completed",
        "aligned": evidence["aligned"],
        "matrix": evidence["cell_rows"],
        "items": evidence["items"],
        "effects": evidence["effects"],
        "identity": evidence["identity"],
        "confidence_intervals": evidence["confidence_intervals"],
        "ci_method": evidence["ci_method"],
        "mcnemar": evidence["mcnemar"],
        "diagnosis": diagnosis,
        "interventions": [probe.model_dump() for probe in probes],
        "gate": gate,
        "joint": joint,
        "parent_metrics": joint["parent_metrics"],
        "start_version": evidence["start_version"],
        "notes": [
            f"四格真跑 {sum(len(rows) for rows in evidence['items'].values())} 条配对样本（{evidence['aligned']['question_count']} 题 × {len(seeds)} 种子 × 4 格）",
            f"判定读未覆盖账本重算的权威读数；证据批 {evidence['eval_batch_id']}",
        ],
    }
    stored = ledger.transition(run_id, "completed", **public_row(row))
    return stored


def _on_cell(
    ledger: Any,
    run_id: str,
    case: Mapping[str, Any],
    cell: str,
    block: Mapping[str, Any],
    *,
    progress: Callable[[str], None] | None,
) -> None:
    """每格落一次心跳：失联回收要能看到进度，而不是等四格全跑完。"""
    try:
        ledger.heartbeat(run_id)
    except Exception:
        pass
    if progress is not None:
        progress(cell)


def blocked_detail(run_row: Mapping[str, Any]) -> dict[str, Any]:
    """无结果时的空值投影：矩阵与统计一律留空，只给状态、原因与失败清单。"""
    reason = str(run_row.get("error") or "运行尚未完成")
    notes = [str(note) for note in run_row.get("notes") or []]
    return {
        "id": str(run_row.get("id") or ""),
        "case_id": str(run_row.get("case_id") or ""),
        "status": str(run_row.get("status") or "queued"),
        "preset_kind": str(run_row.get("preset_kind") or ""),
        "domains": list(run_row.get("domains") or []),
        "matrix": [],
        "effects": {},
        "confidence_intervals": {},
        "interventions": [],
        "failures": [dict(item) for item in run_row.get("failures") or []],
        "notes": [*notes, f"本轮无评测结果：{reason}"],
    }


def detail_for(run_row: Mapping[str, Any]) -> dict[str, Any]:
    """账本行 → 共享响应体（校验即在这里发生，缺结果走空值 + 说明）。"""
    row = dict(run_row)
    if row.get("matrix"):
        return projection_for(row).model_dump()
    empty = blocked_detail(row)
    for key in ("aligned", "diagnosis", "interventions", "gate", "identity", "ci_method", "mcnemar", "parent_metrics"):
        if row.get(key):
            empty[key] = row[key]
    return projection_for(empty).model_dump()


async def drain_queue(
    settings: Any,
    ledger: Any,
    *,
    store: Any,
    active_baseline: Mapping[str, Any] | None = None,
    thresholds: GateThresholds | None = None,
    limit: int = 4,
    progress: Callable[[str], None] | None = None,
) -> list[dict[str, Any]]:
    """队列式一次性消费：领到多少跑多少，跑完即退出（迭代 8 才引入常驻调度）。"""
    worker = socket.gethostname()
    done: list[dict[str, Any]] = []
    ledger.abandon_stale()
    for _ in range(max(1, int(limit))):
        claimed = ledger.claim_next(worker=worker)
        if claimed is None:
            break
        done.append(
            await execute_run(
                settings,
                ledger,
                claimed,
                store=store,
                active_baseline=active_baseline,
                thresholds=thresholds,
                progress=progress,
            ),
        )
    return done


async def run_once_case(
    settings: Any,
    ledger: Any,
    case_id: str,
    *,
    store: Any,
    subject: str = "",
    idempotency_key: str = "",
    active_baseline: Mapping[str, Any] | None = None,
    thresholds: GateThresholds | None = None,
    progress: Callable[[str], None] | None = None,
) -> dict[str, Any]:
    """受控一次性入口：受理 + 立即执行，供 CLI 与自检使用（HTTP 走队列，不直接跑）。"""
    row, created = ledger.create_run(
        case_id,
        idempotency_key=idempotency_key or f"cli-{case_id}",
        subject=subject,
    )
    if not created and str(row.get("status")) in {"completed", "failed", "blocked"}:
        return row
    return await execute_run(
        settings,
        ledger,
        row,
        store=store,
        active_baseline=active_baseline,
        thresholds=thresholds,
        progress=progress,
    )


__all__ = [
    "detail_for",
    "drain_queue",
    "execute_run",
    "run_once_case",
]
