"""迭代 7 的离线自检：把验收方会独立复跑判据，逐条写成可执行断言。

与 :func:`evolution_center.bootstrap.verify` 同一取向——自检不是"跑通了就打勾"，而是
**同时验证红侧**：缺配对、截断项目、重复键、跨格锚点漂移、换绑报告、同 ID 改写内容、
活跃基线被取代、快照内容不一致、只读身份写账本、盲测素材外泄，这十条必须各自报错。
绿侧则是四格真跑出来的效应分解、配对置信区间、McNemar、归因准确率与门控结论。

命令入口见 :mod:`agent_ontology_rsi.cli` 的 ``counterfactual-verify``：内存链路即可跑完，
带 PostgreSQL 时额外核对写侧凭据边界（页面身份 demo_release 只能 SELECT）。
"""

from __future__ import annotations

import asyncio
import copy
import json
from typing import Any, Mapping, Sequence

from ..evolution_center.contracts import GateThresholds
from ..release_center.ledger import make_ledger as make_release_ledger
from .contracts import (
    BOOTSTRAP_RESAMPLES,
    CELLS,
    CI_UNIT,
    CONFLICT_BLOCK_PP,
    EFFECT_KEYS,
    MCNEMAR_METHOD,
    ORACLE_BY_ID,
    PRESET_KINDS,
    InvalidMatrix,
    LedgerUnavailable,
    RunForbidden,
    projection_for,
)
from .engine import execute_run
from .joint import snapshot_content_digest, stable_baseline, verify_joint_evidence
from .ledger import (
    InMemoryCounterfactualLedger,
    PUBLIC_CASE_FIELDS,
    audit_seed,
    load_counterfactual_seed,
    make_counterfactual_ledger,
    public_case_row,
)
from .matrix import run_identity, run_matrix, validate_matrix

CELL_LABELS = (
    "ontology",
    "harness",
    "model_version",
    "snapshot_version",
    "dataset_version",
    "evaluation_version",
    "seeds",
    "sample_count",
    "pass_rate",
)
# 判分素材的私有键：出现在同源接口投影里即泄漏（盲测标签/标准答案/判分明细）。
# 题面 id 不在此列——``aligned.questions`` 与失败用例引用是公开面，题面答案才是盲测侧独有。
PRIVATE_KEYS = {
    "agrees",
    "checks",
    "declared",
    "expected",
    "expected_layer",
    "fact_rows",
    "forbidden",
    "oracle",
    "prompt",
    "truth",
}


def _check(name: str, ok: Any, **detail: Any) -> dict[str, Any]:
    return {"check": name, "ok": bool(ok), **detail}


def _walk_keys(node: Any) -> set[str]:
    if isinstance(node, Mapping):
        return set(node) | {key for value in node.values() for key in _walk_keys(value)}
    if isinstance(node, Sequence) and not isinstance(node, (str, bytes)):
        return {key for item in node for key in _walk_keys(item)}
    return set()


async def _gather(settings: Any, store: Any) -> dict[str, Any]:
    """跑一遍三案例 + 一份原始四格证据（后者供红侧构造变异体）。"""
    seed = load_counterfactual_seed(settings)
    ledger = InMemoryCounterfactualLedger.from_seed(seed)
    baseline = stable_baseline(make_release_ledger(settings).rows())
    thresholds = GateThresholds()
    rows: dict[str, dict[str, Any]] = {}
    for case in seed.cases:
        case_id = str(case["id"])
        run_row, _created = ledger.create_run(case_id, idempotency_key=f"verify-{case_id}", subject="verify")
        rows[case_id] = await execute_run(
            settings,
            ledger,
            run_row,
            store=store,
            active_baseline=baseline,
            thresholds=thresholds,
        )
    evidence = await run_matrix(settings, ledger.case("CF-onto-caliber"), store=store, identity=run_identity(settings))
    # 重跑一遍同一案例：换绑检测要看到"两次运行的格绑定逐格一致"，而不是只跑一次就打勾。
    rerun_row, _created = ledger.create_run("CF-onto-caliber", idempotency_key="verify-rerun", subject="verify-rerun")
    rerun = await execute_run(
        settings,
        ledger,
        rerun_row,
        store=store,
        active_baseline=baseline,
        thresholds=thresholds,
    )
    return {"seed": seed, "ledger": ledger, "baseline": baseline, "rows": rows, "evidence": evidence, "rerun": rerun}


def _structure_checks(data: Mapping[str, Any]) -> list[dict[str, Any]]:
    seed = data["seed"]
    problems = audit_seed(seed)
    kinds = [str(case.get("preset_kind") or "") for case in seed.cases]
    return [
        _check(
            "seed-structure",
            not problems,
            problems=problems[:6],
            cases=[str(case["id"]) for case in seed.cases],
            seed_version=seed.version,
        ),
        _check(
            "preset-coverage",
            set(kinds) == set(PRESET_KINDS) and len(kinds) == len(PRESET_KINDS),
            presets=kinds,
            expected=list(PRESET_KINDS),
        ),
    ]


def _run_checks(data: Mapping[str, Any]) -> list[dict[str, Any]]:
    rows: Mapping[str, dict[str, Any]] = data["rows"]
    out: list[dict[str, Any]] = []
    incomplete = {
        case_id: {"status": row.get("status"), "error": str(row.get("error") or "")[:200], "failures": row.get("failures")}
        for case_id, row in rows.items()
        if str(row.get("status")) != "completed"
    }
    out.append(_check("case-runs-completed", not incomplete, incomplete=incomplete, ran=sorted(rows)))

    missing_labels: dict[str, Any] = {}
    residuals: dict[str, Any] = {}
    effects: dict[str, Any] = {}
    accuracy: dict[str, Any] = {}
    gates: dict[str, Any] = {}
    confirmed: list[str] = []
    mcnemar_seen: dict[str, Any] = {}
    intervals: dict[str, Any] = {}
    for case_id, row in rows.items():
        cells = [dict(item) for item in row.get("matrix") or []]
        absent = [
            f"{cell.get('cell')}.{key}"
            for cell in cells
            for key in CELL_LABELS
            if cell.get(key) in (None, "", [])
        ]
        if len(cells) != len(CELLS) or absent or [cell.get("cell") for cell in cells] != list(CELLS):
            missing_labels[case_id] = {"cells": [cell.get("cell") for cell in cells], "absent": absent[:8]}
        identity = dict(row.get("identity") or {})
        residual = float(identity.get("residual_pp") or 0.0)
        residuals[case_id] = residual
        effects[case_id] = {key: row.get("effects", {}).get(key) for key in EFFECT_KEYS}
        if not bool(identity.get("verified")) or abs(residual) > 1e-6:
            missing_labels.setdefault("identity", {})[case_id] = identity
        diagnosis = dict(row.get("diagnosis") or {})
        accuracy[case_id] = diagnosis.get("attribution_accuracy")
        if str(diagnosis.get("confidence")) == "confirmed":
            confirmed.append(case_id)
        gate = dict(row.get("gate") or {})
        gates[case_id] = {"status": gate.get("status"), "allowed": gate.get("joint_release_allowed")}
        mcnemar_seen[case_id] = row.get("mcnemar")
        intervals[case_id] = {
            key: {"unit": (row.get("ci_method") or {}).get(key, {}).get("unit"), "resamples": (row.get("ci_method") or {}).get(key, {}).get("resamples")}
            for key in EFFECT_KEYS
        }

    out.append(_check("matrix-cell-labels", not missing_labels, detail=missing_labels))
    out.append(_check("identity-residual-zero", all(abs(value) <= 1e-6 for value in residuals.values()), residuals=residuals, effects=effects))
    low = {key: value for key, value in accuracy.items() if value is None or float(value) < 0.85}
    out.append(_check("attribution-accuracy-ge-85", not low, accuracy=accuracy, below=low))
    out.append(_check("attribution-confirmed-preset", bool(confirmed), confirmed_cases=confirmed))

    unit_ok = all(
        (row.get("ci_method") or {}).get(key, {}).get("unit") == CI_UNIT
        and int((row.get("ci_method") or {}).get(key, {}).get("resamples") or 0) >= BOOTSTRAP_RESAMPLES
        for row in rows.values()
        for key in EFFECT_KEYS
    )
    out.append(_check("paired-bootstrap-documented", unit_ok, intervals=intervals, expected_unit=CI_UNIT, expected_resamples=BOOTSTRAP_RESAMPLES))
    mcnemar_ok = all(
        str(block.get("method")) == MCNEMAR_METHOD and block.get("p_value") is not None
        for block in mcnemar_seen.values()
    )
    out.append(_check("mcnemar-reported", mcnemar_ok, mcnemar=mcnemar_seen))
    return out


def _gate_checks(data: Mapping[str, Any]) -> list[dict[str, Any]]:
    rows: Mapping[str, dict[str, Any]] = data["rows"]
    coupling = str(next((key for key in rows if str(rows[key].get("preset_kind")) == "coupling"), ""))
    others = [key for key in rows if key != coupling]
    detail: dict[str, Any] = {}
    ok = bool(coupling)
    if coupling:
        gate = dict(rows[coupling].get("gate") or {})
        interaction = float((rows[coupling].get("effects") or {}).get("interaction_pp") or 0.0)
        detail["coupling"] = {"case": coupling, "interaction_pp": interaction, "gate": gate.get("status"), "reasons": gate.get("reasons")}
        ok = ok and interaction < CONFLICT_BLOCK_PP and gate.get("status") == "blocked" and not gate.get("joint_release_allowed")
    for key in others:
        gate = dict(rows[key].get("gate") or {})
        interaction = float((rows[key].get("effects") or {}).get("interaction_pp") or 0.0)
        detail[key] = {"interaction_pp": interaction, "gate": gate.get("status")}
        # 交互项未越下限并不等于必然放行：其它绑定条件同样可以阻断，这里只断言"未因交互项阻断"。
        ok = ok and not any("低于下限" in str(reason) for reason in gate.get("reasons") or [])
    out = [_check("coupling-interaction-blocks-joint", ok, detail=detail, limit_pp=CONFLICT_BLOCK_PP)]
    passing = [key for key in others if str((rows[key].get("gate") or {}).get("status")) == "pass"]
    out.append(_check("non-conflicting-preset-passes", len(passing) == len(others), passed=passing, gates={key: (rows[key].get("gate") or {}).get("status") for key in others}))

    # 门控契约两端必须同版本：迭代 6 阈值与迭代 7 证据块各自声明，漂移即判定失效。
    from .joint import JOINT_CONTRACT_VERSION

    out.append(
        _check(
            "gate-joint-contract-agreement",
            GateThresholds().joint_contract_version == JOINT_CONTRACT_VERSION,
            gate_contract=GateThresholds().joint_contract_version,
            evidence_contract=JOINT_CONTRACT_VERSION,
        )
    )
    # 判定输出必须自证绑定：契约版本 + 现役基线 + 四格报告摘要 + 证据批号，缺一不可。
    binding: dict[str, Any] = {}
    for case_id, row in rows.items():
        bound = dict((row.get("gate") or {}).get("bound_to") or {})
        missing = [
            key
            for key, present in (
                ("contract_version", bool(bound.get("contract_version"))),
                ("baseline", bool(bound.get("baseline"))),
                ("reports", len(bound.get("reports") or {}) == len(CELLS)),
                ("snapshot", bool(bound.get("snapshot"))),
                ("eval_batch_id", bool(bound.get("eval_batch_id"))),
            )
            if not present
        ]
        if bound.get("contract_version") != JOINT_CONTRACT_VERSION:
            missing.append("contract_version 值不符")
        binding[case_id] = {"missing": missing, "bound_to": {key: bound.get(key) for key in ("contract_version", "baseline", "snapshot")}}
    out.append(_check("gate-binding-complete", all(not row["missing"] for row in binding.values()), binding=binding))
    return out


def _rejection_checks(case: Mapping[str, Any], evidence: Mapping[str, Any], seeds: Sequence[int]) -> list[dict[str, Any]]:
    """红侧：缺配对/截断/重复键/跨格锚点漂移/轴值不符这五种不齐形态必须各自拒绝出具矩阵。"""
    cells = {cell: copy.deepcopy(dict(block)) for cell, block in (evidence.get("cells") or {}).items()}
    modes: dict[str, Any] = {}
    mutations = {
        "missing-pair": lambda rows: rows["D"]["items"].pop(),
        "truncated-items": lambda rows: rows["B"].__setitem__("items", list(rows["B"]["items"])[:1]),
        # 覆盖而非追加：条数不变，才会真正走到"重复配对键"分支而不是先撞上截断。
        "duplicate-key": lambda rows: rows["C"]["items"].__setitem__(1, dict(rows["C"]["items"][0])),
        # 整格一起换：格内仍自洽，撞的是"跨格锚点漂移"这条（配对证据不可混用）。
        "anchor-drift": lambda rows: [
            row["envelope"].__setitem__("enterprise.data_snapshot", "D_other") for row in rows["D"]["items"]
        ],
        # 轴取值与声明不符：格标签不能靠代填轴名冒充对照格。
        "axis-mismatch": lambda rows: rows["A"]["axes"].__setitem__("harness", "H1"),
    }
    for name, mutate in mutations.items():
        working = copy.deepcopy(cells)
        mutate(working)
        try:
            modes[name] = {"rejected": False, "aligned": validate_matrix(case, working, seeds=seeds)}
        except InvalidMatrix as error:
            modes[name] = {"rejected": True, "detail": str(error)[:160]}
        except Exception as error:  # 其它异常也算"没按契约拒绝"，需要显式暴露
            modes[name] = {"rejected": False, "unexpected": f"{type(error).__name__}: {error}"[:160]}
    return [_check("matrix-rejection-modes", all(row["rejected"] for row in modes.values()), modes=modes)]


def _joint_tamper_checks(data: Mapping[str, Any], store: Any) -> list[dict[str, Any]]:
    """红侧：联合证据的绑定破坏必须各自被读取侧复核检出（含"重跑取代旧运行"这一条）。"""
    rows: Mapping[str, dict[str, Any]] = data["rows"]
    ledger = data["ledger"]
    candidates = [rows[next(iter(rows))], dict(data.get("rerun") or {})]
    # 报告归属最新一次运行，"干净"参照只能取当前持有报告的那一行。
    row = next((cand for cand in candidates if cand.get("matrix") and _reports_for(ledger, cand)), candidates[0])
    case_id = str(row.get("case_id") or "")
    reports = {cell: dict(item) for cell, item in _reports_for(ledger, row)}
    joint = dict(row.get("joint") or {})
    baseline = dict(data["baseline"] or {})
    content = snapshot_content_digest(store, str((joint.get("snapshot") or {}).get("data_snapshot") or ""))
    scenarios: dict[str, Any] = {}

    def note(name: str, problems: list[str], expect: str) -> None:
        hit = any(expect in text for text in problems)
        scenarios[name] = {"detected": hit, "problems": problems[:3]}

    note("clean", verify_joint_evidence(joint, reports=reports, active_baseline=baseline, snapshot_content=content), "")
    rebound = {cell: {**dict(report), "id": f"{report['id']}-other"} for cell, report in reports.items()}
    note(
        "rebound-report",
        verify_joint_evidence(joint, reports=rebound, active_baseline=baseline, snapshot_content=content),
        "换绑",
    )
    rewritten = {cell: dict(report) for cell, report in reports.items()}
    first = str(next(iter(rewritten)))
    aggregate = dict(rewritten[first].get("aggregate") or {})
    aggregate["pass_rate"] = float(aggregate.get("pass_rate") or 0.0) + 0.5
    rewritten[first]["aggregate"] = aggregate
    note(
        "same-id-content-drift",
        verify_joint_evidence(joint, reports=rewritten, active_baseline=baseline, snapshot_content=content),
        "同 ID 被改写",
    )
    stale_baseline = dict(baseline)
    stale_baseline["release_id"] = "R_replaced"
    note(
        "baseline-superseded",
        verify_joint_evidence(joint, reports=reports, active_baseline=stale_baseline, snapshot_content=content),
        "活跃基线",
    )
    drifted = dict(content)
    drifted["content_digest"] = "sha256:deadbeef"
    note(
        "snapshot-content-drift",
        verify_joint_evidence(joint, reports=reports, active_baseline=baseline, snapshot_content=drifted),
        "冻结投影内容",
    )
    missing = {cell: report for cell, report in reports.items() if cell != "C"}
    note("missing-cell", verify_joint_evidence(joint, reports=missing, active_baseline=baseline, snapshot_content=content), "C 格报告缺失")
    # 重跑取代：报告行按 report_id 迁移到最新运行，被取代的旧运行再复核只能读到"缺失"，
    # 于是旧门控结论不可沿用——这条不靠人工构造，走的是真实重跑路径。
    superseded = next((cand for cand in candidates if cand is not row and cand.get("matrix")), None)
    if superseded:
        old_joint = dict(superseded.get("joint") or {})
        old_reports = {cell: dict(item) for cell, item in _reports_for(ledger, superseded)}
        problems = verify_joint_evidence(old_joint, reports=old_reports, active_baseline=baseline, snapshot_content=content)
        scenarios["rerun-supersedes-first"] = {
            "detected": bool(old_joint) and not old_reports,
            "problems": problems[:3],
            "first_run": superseded.get("id"),
            "current_run": row.get("id"),
        }
    else:
        scenarios["rerun-supersedes-first"] = {"detected": False, "problems": ["未取得重跑运行行"]}
    ok = all(
        scenarios[key]["detected"]
        for key in (
            "rebound-report",
            "same-id-content-drift",
            "baseline-superseded",
            "snapshot-content-drift",
            "missing-cell",
            "rerun-supersedes-first",
        )
    ) and not scenarios["clean"]["problems"]
    return [_check("joint-evidence-binding-recheck", ok, scenarios=scenarios, subject_case=case_id, subject_run=row.get("id"))]


def _reports_for(ledger: Any, row: Mapping[str, Any]) -> list[tuple[str, dict[str, Any]]]:
    out: list[tuple[str, dict[str, Any]]] = []
    for stored in ledger.cell_reports(str(row.get("id") or "")):
        out.append((str(stored.get("cell") or stored.get("side") or ""), dict(stored)))
    return out


def _anchor_checks(data: Mapping[str, Any]) -> list[dict[str, Any]]:
    """启动锚点：对照格锁活跃稳定包、候选格另绑一棵资产树，且重跑不换绑（在途运行不被顶包）。"""
    baseline = dict(data.get("baseline") or {})
    rerun = dict(data.get("rerun") or {})
    detail: dict[str, Any] = {}
    for case_id, row in data["rows"].items():
        cells = {str(item.get("cell")): dict(item) for item in row.get("matrix") or []}
        joint = dict(row.get("joint") or {})
        start = dict(row.get("start_version") or {})
        binding = dict(joint.get("baseline") or {})
        locked = bool(baseline) and str(binding.get("release_bundle_id") or "") == str(baseline.get("release_bundle_id") or "")
        against = [cell for cell in CELLS if cells.get(cell) and cells[cell].get("release_bundle_id") == baseline.get("release_bundle_id")]
        candidate = [cell for cell in CELLS if cells.get(cell) and cells[cell].get("release_bundle_id") != baseline.get("release_bundle_id")]
        start_matches = (
            str(start.get("release_bundle_id") or "") == str(cells.get("A", {}).get("release_bundle_id") or "")
            and str(start.get("harness_version") or "")
            == str(((joint.get("cells") or {}).get("A") or {}).get("anchors", {}).get("harness_version") or "")
            and all(str(start.get(key) or "") == str(cells.get("A", {}).get(key) or "") for key in ("snapshot_version", "dataset_version", "model_version"))
        )
        rerun_cells = {str(item.get("cell")): dict(item) for item in rerun.get("matrix") or []}
        again = {
            cell: str(rerun_cells.get(cell, {}).get("release_bundle_id") or "")
            == str(cells.get(cell, {}).get("release_bundle_id") or "")
            for cell in CELLS
        }
        detail[case_id] = {
            "baseline_bundle": baseline.get("release_bundle_id"),
            "joint_binding": binding,
            "against_baseline_cells": against,
            "candidate_cells": candidate,
            "start_version": {key: start.get(key) for key in ("release_bundle_id", "harness_version", "ontology", "snapshot_version")},
            "start_matches_cell_a": start_matches,
            "rerun_bundle_same": again,
            "locked": locked and start_matches and bool(against) and bool(candidate) and all(again.get(cell, False) for cell in CELLS),
        }
    return [_check("start-anchor-locked", all(row["locked"] for row in detail.values()), detail=detail, baseline=baseline)]


def _evidence_handles(row: Mapping[str, Any]) -> list[str]:
    """一次运行里所有指向实况轨迹的引用（探针证据 + 首偏离留痕）。"""
    records: list[Mapping[str, Any]] = []
    for intervention in row.get("interventions") or []:
        records.extend(item for item in intervention.get("evidence") or [] if isinstance(item, Mapping))
    diagnosis = row.get("diagnosis")
    if isinstance(diagnosis, Mapping):
        records.extend(item for item in diagnosis.get("first_deviations") or [] if isinstance(item, Mapping))
    return [str(item["trace_id"]) for item in records if item.get("trace_id")]


def _isolation_checks(settings: Any, data: Mapping[str, Any], store: Any) -> list[dict[str, Any]]:
    """写侧凭据边界 + 干预留痕 + 证据句柄可回放 + 投影收口。"""
    out: list[dict[str, Any]] = []
    readonly = make_counterfactual_ledger(settings, writer=False)
    refused: list[str] = []
    for label, call in (
        ("transition", lambda: readonly.transition("cfr-x", "running")),
        ("record_cell_report", lambda: readonly.record_cell_report("cfr-x", {"id": "r1", "cell": "A"})),
        ("claim_next", lambda: readonly.claim_next(worker="online")),
        ("heartbeat", lambda: readonly.heartbeat("cfr-x")),
        ("abandon_stale", lambda: readonly.abandon_stale()),
    ):
        try:
            call()
        except Exception as error:  # noqa: BLE001 - 只关心"是否拒绝"
            if type(error).__name__ in {"LedgerUnavailable", "LookupError", "InvalidMatrix", "ValueError"}:
                refused.append(label)
                continue
            raise
        refused.append(f"{label}:未拒绝")
    out.append(_check("readonly-identity-cannot-write", all(":未拒绝" not in item for item in refused), refused=refused, backend=settings.store_backend))
    # 受理面与评测写面必须分开：页面身份能投 case_id（受控入口），但不能推进状态也不能落报告。
    # 这里在**内存副本**上验形状，避免向共享库塞一条会被后续 drain 领走的 queued 行。
    from .ledger import InMemoryCounterfactualLedger

    page = InMemoryCounterfactualLedger.from_seed(data["seed"], writer=False, submit=True)
    forged: list[str] = []
    for label, call in (
        ("transition", lambda: page.transition("cfr-x", "completed", matrix=[{"cell": c} for c in CELLS])),
        ("record_cell_report", lambda: page.record_cell_report("cfr-x", {"id": "r1", "cell": "A"})),
        ("claim_next", lambda: page.claim_next(worker="page")),
    ):
        try:
            call()
        except LedgerUnavailable:
            forged.append(label)
    queued, _created = page.create_run("CF-onto-caliber", idempotency_key="verify-page-plane", subject="page")
    out.append(
        _check(
            "submit-plane-is-enqueue-only",
            len(forged) == 3 and str(queued.get("status") or "") == "queued" and not queued.get("matrix"),
            refused_writes=forged,
            accepted=queued.get("id"),
            status=queued.get("status"),
            online_submit=getattr(readonly, "submit", False),
            online_writer=getattr(readonly, "writer", False),
        )
    )

    # 同一把键换签名身份复用：受理单属于按下它的人，403 且不回吐对方的 run_id。
    theft: dict[str, Any]
    try:
        hijacked, _created = page.create_run("CF-onto-caliber", idempotency_key="verify-page-plane", subject="another-page")
        theft = {"rejected": False, "receipt": str(hijacked.get("id"))}
    except RunForbidden as error:
        theft = {"rejected": True, "detail": str(error)}
    out.append(
        _check(
            "idempotency-key-is-per-subject",
            theft["rejected"] is True and not theft.get("receipt") and "cfr-" not in theft.get("detail", ""),
            **theft,
        )
    )

    probes: dict[str, Any] = {}
    unregistered: list[str] = []
    sole_cause: list[str] = []
    evidenceless: list[str] = []
    for case_id, row in (data["rows"]).items():
        for record in row.get("interventions") or []:
            if str(record.get("id")) not in ORACLE_BY_ID:
                unregistered.append(f"{case_id}/{record.get('id')}")
            if str(record.get("operator") or "") != ORACLE_BY_ID.get(str(record.get("id")), {}).get("operator"):
                unregistered.append(f"{case_id}/{record.get('id')}:算子名不来自登记契约")
            if record.get("sole_cause"):
                sole_cause.append(f"{case_id}/{record.get('id')}")
            if record.get("recovered") and not (record.get("evidence") or []):
                evidenceless.append(f"{case_id}/{record.get('id')}")
        probes[case_id] = [
            {
                "id": record.get("id"),
                "cell": record.get("cell"),
                "layer": record.get("layer"),
                "recovered": record.get("recovered"),
                "seeds": record.get("recovery_seeds"),
                "sufficient": record.get("sufficient_improvement"),
            }
            for record in row.get("interventions") or []
        ]
    out.append(
        _check(
            "oracle-intervention-evidence",
            not unregistered and not sole_cause and not evidenceless and bool(probes),
            probes=probes,
            unregistered=unregistered,
            sole_cause=sole_cause,
            evidenceless=evidenceless,
        ),
    )

    # 证据引用要回放得动，"可追溯"才成立：离线链的封套一旦越出 TraceEnvelope 声明的字段，
    # 轨迹整条落进隔离区，落账的 trace_id 就只是一个看起来能点的字符串（谁都查不到）。
    handles = sorted({handle for row in data["rows"].values() for handle in _evidence_handles(row)})
    origins = store.trace_origins(handles) if handles else {}
    missing = [handle for handle in handles if handle not in origins]
    quarantined = {str(entry.trace_id) for entry in store.quarantined(200) if entry.trace_id}
    isolated = [handle for handle in handles if handle in quarantined]
    unreadable = [handle for handle in handles if handle in origins and store.trace(handle) is None]
    out.append(
        _check(
            "evidence-trace-resolvable",
            bool(handles) and not missing and not isolated and not unreadable,
            handles=len(handles),
            missing=missing[:6],
            quarantined=isolated[:6],
            unreadable=unreadable[:6],
        )
    )

    # 证据句柄落账后还要"内容说得过去"：记录的 ontology.browse 若只写裁剪后的尾巴，
    # H0/H1 的召回差异就只是统计里的两个数字，没人能看出是被策略切掉的——所以这里直接读轨迹正文，
    # 要求每条 browse 都带 returned_before_trim，且候选确实被切短过，且策略不同的两格读数不同。
    sampled: dict[str, Any] = {"browse": 0, "untagged": [], "never_cut": True}
    for row in data["rows"].values():
        for handle in sorted(set(_evidence_handles(row)))[:120]:
            document = store.trace(handle) or {}
            for event in document.get("events") or []:
                if event.get("name") != "ontology.browse":
                    continue
                policy = (event.get("payload") or {}).get("retrieval_policy") or {}
                before = policy.get("returned_before_trim")
                after = len((event.get("payload") or {}).get("returned_ids") or [])
                sampled["browse"] += 1
                if before is None or before < after:
                    sampled["untagged"].append({"trace": handle[:8], "before": before, "after": after})
                elif before > after:
                    sampled["never_cut"] = False
    cross_cell = {}
    kinds = {str(case["id"]): str(case.get("preset_kind") or "") for case in data["seed"].cases}
    for case_id, row in data["rows"].items():
        cells = {str(cell.get("cell")): cell for cell in row.get("matrix") or []}
        left, right = cells.get("B"), cells.get("D")
        if not left or not right:
            continue
        policy_key = "ontology_retrieval"
        if (left.get("components") or {}).get(policy_key) != (right.get("components") or {}).get(policy_key):
            cross_cell[case_id] = {
                "preset": kinds.get(case_id),
                "retrieval": [(left.get("components") or {}).get(policy_key), (right.get("components") or {}).get(policy_key)],
                "pass_rate": [left.get("pass_rate"), right.get("pass_rate")],
            }
    # 只要求检索预设案例被策略改动打痛：本体预设的 B/D 同为满分是事实，不是裁剪没生效。
    drift_cells = {key: item for key, item in cross_cell.items() if item["preset"] == "retrieval"}
    out.append(
        _check(
            "retrieval-trim-recorded",
            bool(sampled["browse"]) and not sampled["untagged"] and not sampled["never_cut"]
            and bool(drift_cells) and all(len({*item["pass_rate"]}) == 2 for item in drift_cells.values()),
            browse=sampled["browse"],
            untagged=sampled["untagged"][:6],
            no_cut_observed=sampled["never_cut"],
            drift_cells=drift_cells,
            other_cells=cross_cell,
        )
    )

    leaked: dict[str, Any] = {}
    for case_id, row in (data["rows"]).items():
        detail = projection_for(dict(row)) if row.get("matrix") else projection_for(_blocked(row))
        payload = detail.model_dump()
        text = json.dumps(payload, ensure_ascii=False)
        hits = sorted(PRIVATE_KEYS & _walk_keys(payload))
        case = next((c for c in data["seed"].cases if str(c["id"]) == case_id), {})
        value_hits = sorted({label for label in _blind_canaries(case) if label in text})
        if hits or value_hits:
            leaked[case_id] = {"keys": hits, "blind_values": value_hits[:6]}
    out.append(_check("projection-leak-free", not leaked, leaked=leaked, private_keys=sorted(PRIVATE_KEYS)))
    return out


def _blind_canaries(case: Mapping[str, Any]) -> set[str]:
    """盲测侧独有字面量：Oracle 指令文本与标准答案约束 id，长度阀避开与公开字段同名的短值。"""
    out: set[str] = set()
    for plan in case.get("interventions") or []:
        for value in (plan.get("injected") or {}).values():
            if isinstance(value, str) and len(value) >= 12:
                out.add(value)
            elif isinstance(value, Mapping):
                out.update(str(item) for item in value.values() if isinstance(item, str) and len(item) >= 12)
    for question in case.get("questions") or []:
        cite = str((question.get("oracle") or {}).get("cite_constraint") or "")
        if cite:
            out.add(cite)
    return out


def _blocked(row: Mapping[str, Any]) -> dict[str, Any]:
    from .engine import blocked_detail

    return blocked_detail(row)


def _http_surface_checks() -> list[dict[str, Any]]:
    """结构自检：在线面只暴露三条路径（列表/详情/受理），案例列表只出公开字段。"""
    from fastapi import FastAPI

    from .http import router

    app = FastAPI()
    app.include_router(router)
    # FastAPI 0.166 把 include_router 收成一个路由节点，路径要经 openapi 视图展开才可见。
    surface = {path: sorted(block) for path, block in app.openapi()["paths"].items()}
    expected = {
        "/api/counterfactual/cases": ["get"],
        "/api/counterfactual/runs": ["get", "post"],
        "/api/counterfactual/runs/{run_id}": ["get"],
    }
    stripped = public_case_row({"id": "X", "title": "T", "domains": ["d"], "questions": [{"truth": 1}], "snapshot": {"a": 1}})
    return [
        _check("http-surface-minimal", surface == expected, surface=surface, expected=expected),
        _check("case-list-projection", set(stripped) <= set(PUBLIC_CASE_FIELDS), row=stripped),
    ]


def verify(settings: Settings) -> dict[str, Any]:
    """同步入口：CLI 与 selfcheck 都走这里，返回 ``{ok, checks, summary}``。"""
    return asyncio.run(_verify(settings))


async def _verify(settings: Any) -> dict[str, Any]:
    from ..store import build_store

    store = build_store(settings)
    data = await _gather(settings, store)
    case = data["ledger"].case("CF-onto-caliber")
    seeds = [int(seed) for seed in (case.get("statistics") or {}).get("seeds") or []]
    checks: list[dict[str, Any]] = []
    checks.extend(_structure_checks(data))
    checks.extend(_run_checks(data))
    checks.extend(_gate_checks(data))
    checks.extend(_rejection_checks(case, data["evidence"], seeds))
    checks.extend(_joint_tamper_checks(data, store))
    checks.extend(_anchor_checks(data))
    checks.extend(_isolation_checks(settings, data, store))
    checks.extend(_http_surface_checks())
    failed = [row["check"] for row in checks if not row["ok"]]
    return {
        "ok": not failed,
        "checks": checks,
        "summary": {
            "total": len(checks),
            "failed": failed,
            "cases": {
                case_id: {
                    "status": row.get("status"),
                    "effects": row.get("effects"),
                    "gate": (row.get("gate") or {}).get("status"),
                    "attribution_accuracy": (row.get("diagnosis") or {}).get("attribution_accuracy"),
                    "confidence": (row.get("diagnosis") or {}).get("confidence"),
                }
                for case_id, row in data["rows"].items()
            },
        },
    }


__all__ = ["CELL_LABELS", "PRIVATE_KEYS", "verify"]
