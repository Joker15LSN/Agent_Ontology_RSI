"""迭代 4 的装载与自检：``governance-bootstrap`` / ``governance-verify`` 的唯一实现。

bootstrap 把版本化种子（docker/seed/governance-v1.json）变成一串**真实走完整
八阶段状态机**的工单：五个 workload 触发事件登记（含去重证明）、12 个代表性工单
逐个 drive_to_decision，其中 ⑦ 预设驳回、⑧ 预设回滚，⑨–⑫ 是四类守卫拒绝用例。
verify 不复述规则，只把断言读回 PostgreSQL：状态期望、11 项 DSL 覆盖、重试/幂等/
审计链、探针契约（未登记、过滤白名单、上限 20 行）、影响面双实现对拍、身份隔离
（候选写不进在线版本、页面/只读身份摸不到账本、审计不可改）与守卫回滚零残留，
并核对治理业务投影与版本化种子按 ID + 内容一致（L4 快照锚定的读回证明）。

同一实现同时服务 CLI 与验收——独立验收方复跑得到的就是这里逐条打印的证据。
"""

from __future__ import annotations

import json
from typing import Any, Callable

from .contracts import (
    DecisionForbidden,
    InvalidPatch,
    PATCH_OPS,
    PATCH_OPERATIONS,
    RevisionConflict,
    may_decide,
    parse_patch,
)
from .engine import GovernanceEngine
from .evaluation import FIXED_SEED, HARNESS_ID, SNAPSHOT_ID
from .grants import GOVERNANCE_GRANTS
from .impact import analyze_impact, sql_impact_query
from . import patch as patch_mod
from . import probe as probe_mod
from . import snapshot as snapshot_mod
from .ledger import PostgresGovernanceLedger
from ..identity import (
    AUTHORITATIVE_OWNER,
    GOVERNANCE_APPROVER,
    SECURITY_REVIEWER,
    authenticate,
    mint,
)
from ..runtime import GOVERNANCE_ASSETS_VERSION, Settings, clock_now, load_seed_document

#: 种子文档的期望终局（§2.3 状态机的可复现快照，验收对照同一张表）。
EXPECTED_STATES: dict[str, str] = {
    "iss:evt_coldstart_marketing": "PENDING_APPROVAL",
    "iss:evt_trace_cluster_funnel": "PUBLISHED",
    "iss:evt_user_correction_backorder": "PENDING_APPROVAL",
    "iss:evt_schema_drift_contract": "PENDING_APPROVAL",
    "iss:evt_authoritative_org_reorg": "PENDING_APPROVAL",
    "iss:manual_merge_new_amount": "PENDING_APPROVAL",
    "iss:manual_split_headcount": "REJECTED",
    "iss:manual_hotfix_channel_alias": "ROLLED_BACK",
    "iss:guard_missing_mapping": "INCOMPLETE",
    "iss:guard_authority_override": "INCOMPLETE",
    "iss:guard_dependency_cycle": "INCOMPLETE",
    "iss:guard_temporal_window": "INCOMPLETE",
}

#: 守卫用例的拒绝标记（引擎写入最后一次转换的 reason，见 engine._attempt_validate）。
EXPECTED_GUARD_MARKERS: dict[str, str] = {
    "iss:guard_missing_mapping": "MISSING_MAPPING",
    "iss:guard_authority_override": "AUTHORITY_OVERRIDE",
    "iss:guard_dependency_cycle": "CYCLE",
    "iss:guard_temporal_window": "TEMPORAL",
}

_INFLIGHT_STATES = frozenset({
    "DETECTED", "EVIDENCE_COLLECTED", "GAP_ANALYZED", "PATCH_PROPOSED",
})
# 候选已物化、运行图只在内存：中断后无法续跑，只能整单清零重放。
_UNRESUMABLE_STATES = frozenset({"VALIDATED", "IMPACT_ANALYZED", "GATED"})

_PROBE_TABLES = ("dws_contract_summary", "dws_campaign_cost", "dws_headcount_snapshot")
_VEC384 = "[" + ",".join(["0.013"] * 384) + "]"


def _connect(database_url: str):
    import psycopg
    from psycopg.rows import dict_row

    return psycopg.connect(database_url, connect_timeout=5, row_factory=dict_row)


def load_document(settings: Settings) -> dict[str, Any]:
    path = settings.governance_seed_file
    document = json.loads(path.read_text(encoding="utf-8"))
    if document.get("governance_version") != GOVERNANCE_ASSETS_VERSION:
        raise RuntimeError(
            f"治理种子 {path} 声明 {document.get('governance_version')!r}，期望 {GOVERNANCE_ASSETS_VERSION!r}"
        )
    return document


def _engine(settings: Settings) -> tuple[PostgresGovernanceLedger, GovernanceEngine]:
    from ..ontology.http import make_reader

    ledger = PostgresGovernanceLedger(settings.governance_database_url, clock=lambda: clock_now(settings))
    engine = GovernanceEngine(ledger=ledger, settings=settings, reader=make_reader(settings))
    return ledger, engine


def _identity(settings: Settings, role: str):
    identity = authenticate(settings, f"Bearer {mint(settings, role)}")
    if identity is None:
        raise RuntimeError(f"无法为角色 {role} 建立 Demo 身份")
    return identity


def _load_probe_data(database_url: str, probe_data: dict[str, list[dict[str, Any]]]) -> dict[str, int]:
    """探针替身数据只有装载身份写得进（demo_probe 对 probe_sources 只读，见 0006）。"""
    counts: dict[str, int] = {}
    with _connect(database_url) as connection, connection.cursor() as cursor:
        for table in _PROBE_TABLES:
            rows = probe_data.get(table, [])
            cursor.execute(f"TRUNCATE probe_sources.{table}")  # 表名来自本模块白名单常量
            for row in rows:
                columns = ", ".join(row)
                placeholders = ", ".join(f"%({name})s" for name in row)
                cursor.execute(f"INSERT INTO probe_sources.{table} ({columns}) VALUES ({placeholders})", row)
            counts[table] = len(rows)
        connection.commit()
    return counts


def _reset_issue(writer_url: str, base_ver: str, issue_id: str) -> None:
    """以迁移身份清掉一张中断工单的账本行与候选残行（幂等重放的前提）。"""
    import psycopg

    slug = issue_id.replace("iss:", "").replace(":", "-")[:40]
    like = f"{base_ver}_c{slug}%"
    tables = ("term", "relation", "mapping", "constraint_rule", "evidence", "concept")
    with psycopg.connect(writer_url, autocommit=True) as connection:
        with connection.cursor() as cursor:
            for table in ("evaluation_report", "decision", "issue_transition"):
                cursor.execute(f"DELETE FROM governance.{table} WHERE issue_id = %s", (issue_id,))
            cursor.execute("DELETE FROM governance.issue WHERE id = %s", (issue_id,))
            for table in tables:
                cursor.execute(
                    f"DELETE FROM ontology.{table} WHERE ontology_ver LIKE %s", (like,))
            cursor.execute(
                "DELETE FROM ontology.release WHERE ontology_ver LIKE %s AND status <> 'published'",
                (like,),
            )


def _audit_consistency(record: Any, decisions: list[dict[str, Any]]) -> list[str]:
    """外部真实决策之后必须仍然成立的审计不变量（返回破坏项，空即完好）。"""
    problems: list[str] = []
    if len(record.transitions) != record.revision + 1:
        problems.append(f"transitions={len(record.transitions)} != revision+1={record.revision + 1}")
    if not decisions:
        # 只有回滚的现场：回滚以转换行（而非决策行）入审计，必须能看到末尾的 ROLLED_BACK。
        if record.state != "ROLLED_BACK" or not record.transitions or \
                record.transitions[-1]["state"] != "ROLLED_BACK":
            problems.append("受保护工单既无决策行也无回滚转换留痕")
        return problems
    latest = decisions[-1]
    if int(latest.get("revision_after") or -1) != record.revision:
        problems.append(f"决策 revision_after={latest.get('revision_after')} != revision={record.revision}")
    expected_state = "PUBLISHED" if latest["decision"] == "approve" else "REJECTED"
    if record.state not in {expected_state, "ROLLED_BACK"}:
        problems.append(f"state={record.state} 与最新决策 {latest['decision']} 不衔接")
    return problems


def _protected_issues(
    ledger: PostgresGovernanceLedger,
    document: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, list[str]]]:
    """找出带真实外部签批/回滚的工单，并核对它们的审计链是否仍然自洽。

    外部决策 = 决策行的 ``idempotency_key`` 不属于种子的预设键，或存在一次非预设
    场景的 ``ROLLED_BACK`` 终局（预设回滚由 ``preset_rollback`` 自己重放）。这类工单
    是运行现场的事实，装载必须绕开，不能整单清零重放。
    """
    preset_keys = {
        issue["id"]: {issue["preset_decision"]["idempotency_key"]}
        for issue in document["issues"]
        if issue.get("preset_decision")
    }
    preset_rollback = {
        issue["id"] for issue in document["issues"] if issue.get("preset_rollback")
    }
    protected: dict[str, Any] = {}
    broken: dict[str, list[str]] = {}
    for spec in document["issues"]:
        issue_id = spec["id"]
        record = ledger.fetch(issue_id)
        if record is None:
            continue
        decisions = ledger.list_decisions(issue_id)
        external = [
            d for d in decisions
            if d["idempotency_key"] not in preset_keys.get(issue_id, set())
        ]
        manual_rollback = record.state == "ROLLED_BACK" and issue_id not in preset_rollback
        if not external and not manual_rollback:
            continue
        protected[issue_id] = record
        problems = _audit_consistency(record, external)
        if problems:
            broken[issue_id] = problems
    return protected, broken


#: 这些终态之前的状态按设计保留候选版本行（驳回留审计、发布待切换）；
#: ROLLED_BACK / INCOMPLETE 的候选已被丢弃，不参与"候选是否还在"的判定。
_CANDIDATE_LIVES = frozenset({
    "VALIDATED", "IMPACT_ANALYZED", "GATED", "PENDING_APPROVAL", "REJECTED", "PUBLISHED",
})


def _live_candidate_versions(writer_url: str, base_ver: str) -> set[str]:
    """当前库里真正带有 term 行的候选版本号集合（seed 重写后这里只剩空集）。"""
    with _connect(writer_url) as connection, connection.cursor() as cursor:
        cursor.execute(
            "SELECT DISTINCT ontology_ver FROM ontology.term WHERE ontology_ver <> %s",
            (base_ver,),
        )
        return {row["ontology_ver"] for row in cursor.fetchall()}


def _rematerialize_candidate(engine: GovernanceEngine, record: Any) -> bool:
    """从工单留存的应用后补丁重建候选版本行，不动任何账本行。

    受保护工单（现场发生过真实签批/回滚）不能被重放改写审计，但 seed 重写会连候选
    资产一起抹掉；这里按 ``PATCH_OPERATIONS`` 的字段白名单把补丁还原成 DSL 原始形状
    （剥掉 apply 时附加的 old/new 差异键），只补写 ontology 行，governance.* 的
    决策/转换/幂等重放记录原样。
    """
    if not record.patch:
        return False
    raw: list[dict[str, Any]] = []
    for entry in record.patch:
        model = PATCH_OPERATIONS.get(str(entry.get("op", "")))
        if model is None:
            return False
        op: dict[str, Any] = {"op": entry["op"], "summary": entry.get("summary", "")}
        op.update({k: v for k, v in entry.items() if k in model.model_fields})
        raw.append(op)
    try:
        operations = parse_patch(raw)
        rows = engine.load_base_rows(record.tenant_id, record.base_version)
        graph = patch_mod.clone_candidate(
            rows, tenant_id=record.tenant_id, base_version=record.base_version,
            candidate_ver=record.candidate_ver,
        )
        patch_mod.apply_patch(graph, operations, source_tier=record.tier, now=engine.now())
        engine.materialize(graph, source_track=engine._source_track(record))
    except Exception:
        return False
    return True


def bootstrap(settings: Settings, *, database_url: str | None = None) -> dict[str, Any]:
    """登记事件 → 建单 → 逐单 drive_to_decision → 应用预设驳回/回滚演示。幂等可重跑。"""
    document = load_document(settings)
    writer_url = database_url or settings.database_url
    if not writer_url:
        raise RuntimeError("治理装载需要迁移身份的连接串（DATABASE_URL）。")
    ledger, engine = _engine(settings)
    ledger.load_fixtures({
        "agents": document["agents"],
        "competency_questions": document["competency_questions"],
        "tasks": document["tasks"],
        "probe_sources": document["probe_sources"],
    })
    probe_counts = _load_probe_data(writer_url, document["probe_data"])
    # L4 业务读数锚定声明的快照版本：从版本化种子确定性物化治理专用只读业务投影。
    try:
        business_snapshot = snapshot_mod.materialize(
            writer_url,
            load_seed_document(settings.seed_file),
            snapshot_id=SNAPSHOT_ID,
            seed=FIXED_SEED,
        )
    except Exception as error:
        business_snapshot = {"error": f"{type(error).__name__}: {str(error)[:200]}"}

    events_created = 0
    for event in document["events"]:
        ledger_event = {
            **event,
            "tenant_id": document["tenant_id"],
            "business_domain": event["domain"],
        }
        if ledger.register_event(ledger_event):
            events_created += 1
    # 同一 dedupe_key 第二次登记必须被拒（五种 workload 触发的事件入口去重证明）。
    duplicate_rejected = not ledger.register_event({
        **document["events"][0],
        "tenant_id": document["tenant_id"],
        "business_domain": document["events"][0]["domain"],
    })

    states: dict[str, str] = {}
    created: list[str] = []
    skipped: list[str] = []
    protected, protected_broken = _protected_issues(ledger, document)
    # 本体装载是 delete-then-insert：候选版本行随重写蒸发。状态机事实（账本行）还在，
    # 但"候选资产保留"也是事实的一部分——非保护单整单重放补回，保护单只补写候选行、
    # 绝不动 governance.* 的审计，两者都必须在返回结构里可见。
    live_versions = _live_candidate_versions(writer_url, document["base_version"])

    def _candidate_wiped(record: Any) -> bool:
        return bool(
            record.candidate_ver
            and record.state in _CANDIDATE_LIVES
            and record.candidate_ver not in live_versions
        )

    rematerialized: list[str] = []
    protected_candidates_missing: list[str] = []
    for spec in document["issues"]:
        issue_id = spec["id"]
        expected = EXPECTED_STATES.get(issue_id)
        if issue_id in protected:
            # 现场已发生过真实的通过/驳回/回滚：账本一字不动，只在候选被 seed 重写抹掉时
            # 按留存的原始 DSL 补写候选版本行，并在返回结构里报告审计自洽性。
            record = protected[issue_id]
            states[issue_id] = record.state
            if _candidate_wiped(record):
                if _rematerialize_candidate(engine, record):
                    rematerialized.append(issue_id)
                    live_versions.add(record.candidate_ver)
                else:
                    protected_candidates_missing.append(issue_id)
            continue
        existing = ledger.fetch(issue_id)
        candidate_gone = existing is not None and _candidate_wiped(existing)
        if existing is not None and existing.state == expected and not candidate_gone:
            skipped.append(issue_id)
            states[issue_id] = existing.state
            continue
        if existing is not None and not candidate_gone and (
            (existing.state == "PENDING_APPROVAL" and expected == "REJECTED")
            or (existing.state == "PUBLISHED" and expected == "ROLLED_BACK")
        ):
            # 中断发生在签批/回滚预设之前：从当前态直接补做预设动作即可。
            # 其余状态≠预设且无外部决策痕迹的（如旧种子残留）才整单清零重放。
            record = existing
        else:
            if existing is not None:
                # 已物化候选之后中断（运行图仅存内存）或旧种子留下的终态错配：整单清零重放。
                _reset_issue(writer_url, document["base_version"], issue_id)
            ledger.create_issue(
                id=issue_id,
                tenant_id=document["tenant_id"],
                business_domain=spec["domain"],
                title=spec["title"],
                reason=spec["reason"],
                source=spec["source"],
                governance_tier=spec["tier"],
                budget=spec["budget"],
                owner_binding=spec.get("owner_binding", ""),
                base_version=document["base_version"],
                evidence_refs=spec["evidence_refs"],
                expected_improvements=spec["expected_improvements"],
            )
            created.append(issue_id)
        record = engine.drive_to_decision(issue_id, meta={"proposals": spec.get("proposals", [])})
        preset = spec.get("preset_decision")
        if preset and record.state == "PENDING_APPROVAL":
            identity = _identity(settings, preset["actor_role"])
            record = ledger.decide(
                grant=GOVERNANCE_GRANTS[preset["actor_role"]],
                subject=identity.subject,
                role=identity.role,
                issue_id=issue_id,
                decision=preset["decision"],
                reason=preset["reason"],
                expected_revision=record.revision,
                idempotency_key=preset["idempotency_key"],
            )
        preset_rollback = spec.get("preset_rollback")
        if preset_rollback and record.state == "PUBLISHED":
            record = engine.rollback(
                issue_id, actor=preset_rollback["actor"], reason=preset_rollback["reason"]
            )
        states[issue_id] = record.state
    # 种子外的真实工单（governance-issue 现场造单、五类信号分诊单）不在 spec 循环里，
    # 但它们的候选同样是"重新初始化后必须保留"的事实：seed 重写抹掉后一律按留存补丁
    # 补写候选行；补不回来的必须显式失败，而不是被 passed=true 掩盖。
    nonseed_rematerialized: list[str] = []
    candidates_unrecoverable: list[str] = []
    spec_ids = {spec["id"] for spec in document["issues"]}
    for summary in ledger.queue():
        if summary.id in spec_ids or not _candidate_wiped(summary):
            continue
        record = ledger.fetch(summary.id)
        if record is not None and _rematerialize_candidate(engine, record):
            nonseed_rematerialized.append(record.id)
            live_versions.add(record.candidate_ver)
        else:
            candidates_unrecoverable.append(summary.id)
    # 终检前重取在盘候选版本集合：spec 重放刚写入的候选必须算数，否则会把刚补好的
    # 工单误报为不可恢复。
    live_versions = _live_candidate_versions(writer_url, document["base_version"])
    for summary in ledger.queue():
        if _candidate_wiped(summary) and summary.id not in candidates_unrecoverable:
            candidates_unrecoverable.append(summary.id)
    mismatches = {
        k: {"expected": EXPECTED_STATES.get(k), "actual": v}
        for k, v in states.items()
        if k not in protected and EXPECTED_STATES.get(k) != v
    }
    return {
        "assets_version": GOVERNANCE_ASSETS_VERSION,
        "probe_rows_loaded": probe_counts,
        "business_snapshot": business_snapshot,
        "events_created": events_created,
        "event_duplicate_rejected_on_replay": duplicate_rejected,
        "issues_created": created,
        "issues_skipped_existing": skipped,
        "issues_protected_user_action": sorted(protected),
        "protected_audit_broken": protected_broken,
        "candidates_rematerialized_after_seed_rewrite": rematerialized,
        "protected_candidates_missing": protected_candidates_missing,
        "nonseed_candidates_rematerialized": nonseed_rematerialized,
        "candidates_unrecoverable": sorted(candidates_unrecoverable),
        "states": states,
        "state_mismatches": mismatches,
        "passed": (
            not mismatches and not protected_broken and not protected_candidates_missing
            and not candidates_unrecoverable and duplicate_rejected
            and "error" not in business_snapshot
        ),
    }


# --------------------------------------------------------------------------- #
# verify：全部断言从运行中的 PostgreSQL 读回
# --------------------------------------------------------------------------- #


def _ops_coverage(ledger: PostgresGovernanceLedger) -> tuple[list[str], list[str]]:
    seen: set[str] = set()
    for issue_id in EXPECTED_STATES:
        record = ledger.fetch(issue_id)
        if record is not None:
            seen.update(op["op"] for op in record.patch)
    return sorted(seen), sorted(set(PATCH_OPS) - seen)


def _guard_cases(ledger: PostgresGovernanceLedger) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for issue_id, marker in EXPECTED_GUARD_MARKERS.items():
        record = ledger.fetch(issue_id)
        last = record.transitions[-1] if record and record.transitions else {}
        out[issue_id] = {
            "state": record.state if record else None,
            "rollback_reason_mentions_zero_residue": "候选事务已整体回滚" in str(last.get("reason", ""))
            or "预算耗尽" in str(last.get("reason", "")),
            "marker_present": marker in str(last.get("reason", "")),
            "reason": str(last.get("reason", ""))[:200],
        }
    return out


def _retry_proof(ledger: PostgresGovernanceLedger) -> dict[str, Any]:
    """③ 的首提案引用不存在的规则 v3：守卫拒绝 → 预算内重试 → 次提案过闸。"""
    record = ledger.fetch("iss:evt_user_correction_backorder")
    assert record is not None
    proposed = [t for t in record.transitions if t["state"] == "PATCH_PROPOSED"]
    failed = [t for t in record.transitions if "校验失败（预算内重试）" in str(t.get("reason", ""))]
    return {
        "patch_proposals": len(proposed),
        "retries_after_guard": len(failed),
        "first_failure": str(failed[0].get("reason", ""))[:160] if failed else "",
        "ok": len(proposed) >= 2 and len(failed) >= 1 and record.state == "PENDING_APPROVAL",
    }


def _idempotency_proof(settings: Settings, document: dict[str, Any]) -> dict[str, Any]:
    """对已决策工单重放同一 Idempotency-Key：同体重放、异体 409、状态纹丝不动。"""
    spec = next(i for i in document["issues"] if "preset_decision" in i)
    preset = spec["preset_decision"]
    issue_id = spec["id"]
    ledger, _ = _engine(settings)
    record = ledger.fetch(issue_id)
    assert record is not None
    identity = _identity(settings, preset["actor_role"])
    grant = GOVERNANCE_GRANTS[preset["actor_role"]]
    replay = ledger.decide(
        grant=grant, subject=identity.subject, role=identity.role, issue_id=issue_id,
        decision=preset["decision"], reason=preset["reason"],
        expected_revision=record.revision, idempotency_key=preset["idempotency_key"],
    )
    conflict = ""
    try:
        ledger.decide(
            grant=grant, subject=identity.subject, role=identity.role, issue_id=issue_id,
            decision=preset["decision"], reason="换一个请求体复用同一个键（必须 409）",
            expected_revision=record.revision, idempotency_key=preset["idempotency_key"],
        )
    except RevisionConflict as error:
        conflict = error.detail
    after = ledger.fetch(issue_id)
    replayed = bool(replay.approval and replay.approval.get("replayed"))
    return {
        "replayed_flag": replayed,
        "conflict_on_different_body": conflict[:120],
        "state_unchanged": after is not None and after.state == "REJECTED",
        "ok": replayed and bool(conflict) and after is not None and after.state == "REJECTED",
    }


def _decision_matrix(settings: Settings) -> dict[str, Any]:
    """L3 授权矩阵：治理签批人 403、只读角色 403，仅与 Owner 绑定一致的权威 Owner 可判。

    现场可能被真实签批推进过（受保护工单），授权判定对“待审批视图”求值，并额外证明
    越权尝试没有改动现场状态。
    """
    from dataclasses import replace

    ledger, _ = _engine(settings)
    record = ledger.fetch("iss:evt_authoritative_org_reorg")
    assert record is not None
    blocked = False
    try:
        ledger.decide(
            grant=GOVERNANCE_GRANTS[GOVERNANCE_APPROVER],
            subject="demo-governance-approver", role=GOVERNANCE_APPROVER,
            issue_id=record.id, decision="approve", reason="越权尝试（L3 不在签批范围）",
            expected_revision=record.revision, idempotency_key="matrix-approver-on-l3",
        )
    except DecisionForbidden:
        blocked = True
    after = ledger.fetch(record.id)
    pending_view = replace(record, state="PENDING_APPROVAL")
    owner_permitted = may_decide(GOVERNANCE_GRANTS[AUTHORITATIVE_OWNER], pending_view, "approve")
    readonly_forbidden = not may_decide(GOVERNANCE_GRANTS[SECURITY_REVIEWER], pending_view, "approve")
    return {
        "approver_forbidden_on_l3": blocked,
        "owner_permitted": owner_permitted,
        "readonly_forbidden": readonly_forbidden,
        "state_unchanged_by_attempt": after is not None and after.state == record.state,
        "ok": bool(blocked and owner_permitted and readonly_forbidden
                   and after is not None and after.state == record.state),
    }


def _rejected(action: Callable[[], Any]) -> str:
    try:
        action()
        return "NOT_REJECTED"
    except InvalidPatch as error:
        return error.detail[:140]


def _probe_contract(settings: Settings) -> dict[str, Any]:
    """探针契约：未登记映射、非白名单过滤列、非法算子、超上限行数全部必须被拒。"""
    ledger, _ = _engine(settings)
    registry = ledger.fixtures("probe_sources")
    source = probe_mod.registration_for(registry, "map:dws_contract_amount_v2")
    out: dict[str, Any] = {}
    out["unregistered_mapping_rejected"] = _rejected(
        lambda: probe_mod.registration_for(registry, "map:sql_new_contract_amount")
    )
    out["unfiltered_column_rejected"] = _rejected(
        lambda: probe_mod.verify_semantic_probe(
            settings.probe_database_url, source, tenant_id="T_ACME",
            sample_filter={"contract_amt_cny": {"eq": 1}},
        )
    )
    out["illegal_operator_rejected"] = _rejected(
        lambda: probe_mod.verify_semantic_probe(
            settings.probe_database_url, source, tenant_id="T_ACME",
            sample_filter={"contract_status": {"like": "%"}},
        )
    )
    out["limit_above_20_rejected"] = _rejected(
        lambda: probe_mod.verify_semantic_probe(
            settings.probe_database_url, source, tenant_id="T_ACME", limit=21
        )
    )
    capped = probe_mod.verify_semantic_probe(
        settings.probe_database_url, source, tenant_id="T_ACME", limit=5
    )
    out["limit_5"] = {"row_count": capped["row_count"], "truncated": capped["truncated"]}
    full = probe_mod.verify_semantic_probe(
        settings.probe_database_url, source, tenant_id="T_ACME"
    )
    with _connect(settings.database_url) as connection, connection.cursor() as cursor:
        cursor.execute(
            "SELECT evidence_id, observed_sample, verified_at, ttl_days FROM ontology.evidence"
            " WHERE ontology_ver = 'O_demo' AND evidence_id = 'evid:probe_contract_status_202612'"
        )
        row = dict(cursor.fetchone() or {})
    stale = probe_mod.revalidate_evidence(row, full)
    out["stale_evidence_detected"] = bool(stale["stale"])
    out["stale_reasons"] = [r[:120] for r in stale["reasons"]]
    rejections_ok = all(
        not out[key].startswith("NOT_REJECTED") for key in out if key.endswith("_rejected")
    )
    out["ok"] = bool(
        rejections_ok
        and out["limit_5"] == {"row_count": 5, "truncated": True}
        and full["row_count"] <= probe_mod.PROBE_LIMIT
        and bool(stale["stale"])
    )
    return out


def _impact_agreement(settings: Settings) -> dict[str, Any]:
    """影响面双实现对拍：内存 BFS 与候选版本上的递归 CTE 给出同一受影响概念集。"""
    ledger, engine = _engine(settings)
    record = ledger.fetch("iss:evt_coldstart_marketing")
    assert record is not None and record.candidate_ver
    seed = "term:metric:contract_amount"
    rows = engine.load_base_rows(record.tenant_id, record.candidate_ver)
    graph = patch_mod.clone_candidate(
        rows, tenant_id=record.tenant_id, base_version=record.candidate_ver,
        candidate_ver=record.candidate_ver,
    )
    items = analyze_impact(
        graph, [seed], agents=ledger.fixtures("agents"), now=engine.now()
    )
    python_set = {i["id"] for i in items if i["kind"] in ("concept", "metric")}
    with _connect(settings.candidate_database_url) as connection, connection.cursor() as cursor:
        cursor.execute(sql_impact_query(record.candidate_ver, seed))
        db_rows = [dict(r) for r in cursor.fetchall()]
        connection.rollback()
    sql_set = {row["affected_node"] for row in db_rows}
    return {
        "candidate_ver": record.candidate_ver,
        "seed": seed,
        "python": sorted(python_set),
        "sql": sorted(sql_set),
        "rules_attached": sorted({r for row in db_rows for r in (row.get("affected_rules") or [])}),
        "agents_attached": sorted(i["id"] for i in items if i["kind"] == "agent"),
        "agree": python_set == sql_set and bool(python_set),
    }


def _scratch_txn(cursor: Any, ver: str, statements: list[tuple[str, dict[str, Any]]]) -> str:
    """在候选写入身份下跑一段一次性事务，返回 'OK' 或 SQLSTATE。整笔回滚，不留痕。"""
    for sql, params in statements:
        cursor.execute(sql, params)
    return "COMMITTED"


def _isolation_probes(settings: Settings) -> dict[str, Any]:
    """身份隔离的读回证明；每个用例独立事务，失败即 SQLSTATE，成功即标记。"""
    probes: dict[str, Any] = {}

    # 1) 候选写入身份对在线版本 O_demo 的 UPDATE 命中 0 行（RLS 直接不可见）。
    with _connect(settings.candidate_database_url) as connection, connection.cursor() as cursor:
        cursor.execute("UPDATE ontology.term SET name = name WHERE ontology_ver = 'O_demo'")
        probes["writer_update_live_rows"] = cursor.rowcount
        connection.rollback()

    def scratch(ver: str, statements: list[tuple[str, dict[str, Any]]]) -> str:
        try:
            with _connect(settings.candidate_database_url) as connection, connection.cursor() as cursor:
                outcome = _scratch_txn(cursor, ver, statements)
                connection.commit()
                # 成功也要清场（探针不残留版本）
                with _connect(settings.candidate_database_url) as cleanup, cleanup.cursor() as c2:
                    for table in ("evidence", "constraint_rule", "mapping", "relation", "term", "concept"):
                        c2.execute(f"DELETE FROM ontology.{table} WHERE ontology_ver = %s", (ver,))
                    c2.execute("DELETE FROM ontology.release WHERE ontology_ver = %s", (ver,))
                    cleanup.commit()
                return outcome
        except Exception as error:
            return str(getattr(error, "sqlstate", type(error).__name__))

    rel_cols = ("tenant_id, ontology_ver, relation_id, source_id, target_id, relation_type, label,"
                " track, business_domain, valid_period, created_at")

    # 2) 权威覆盖：adaptive 事务里 UPDATE 候选版本中的权威行 → BEFORE 触发器 42501。
    probes["authority_override_trigger"] = scratch(
        "O_demo_cverify-ov_a1",
        [
            ("INSERT INTO ontology.release (ontology_ver, status, release_bundle_id)"
             " VALUES (%(ver)s, 'candidate', NULL)", {"ver": "O_demo_cverify-ov_a1"}),
            ("INSERT INTO ontology.concept (tenant_id, ontology_ver, term_id, business_domain, entity_kind)"
             " SELECT tenant_id, %(ver)s, term_id, business_domain, entity_kind FROM ontology.concept"
             " WHERE ontology_ver = 'O_demo' AND term_id = 'term:metric:contract_amount'",
             {"ver": "O_demo_cverify-ov_a1"}),
            ("INSERT INTO ontology.term (tenant_id, ontology_ver, term_id, business_domain, name, aliases,"
             " entity_kind, description, track, governance_tier, owner_role, acl_tags, embedding,"
             " properties, valid_period, created_at)"
             " SELECT tenant_id, %(ver)s, term_id, business_domain, name, aliases, entity_kind, description,"
             " track, governance_tier, owner_role, acl_tags, embedding, properties, valid_period, created_at"
             " FROM ontology.term WHERE ontology_ver = 'O_demo'"
             " AND term_id = 'term:metric:contract_amount' AND track = 'authoritative'",
             {"ver": "O_demo_cverify-ov_a1"}),
            ("SELECT set_config('app.governance_source_track', 'adaptive', true)", {}),
            ("UPDATE ontology.term SET name = '被自适应改写' WHERE ontology_ver = %(ver)s"
             " AND term_id = 'term:metric:contract_amount'", {"ver": "O_demo_cverify-ov_a1"}),
        ],
    )

    # 3) 孤儿权威指标（无映射/证据）→ DEFERRED 指标绑定触发器在 COMMIT 时拒绝。
    probes["metric_binding_trigger"] = scratch(
        "O_demo_cverify-orphan_a1",
        [
            ("INSERT INTO ontology.release (ontology_ver, status, release_bundle_id)"
             " VALUES (%(ver)s, 'candidate', NULL)", {"ver": "O_demo_cverify-orphan_a1"}),
            ("INSERT INTO ontology.concept (tenant_id, ontology_ver, term_id, business_domain, entity_kind)"
             " VALUES ('T_ACME', %(ver)s, 'term:metric:verify_orphan', 'operation_360', 'business_metric')",
             {"ver": "O_demo_cverify-orphan_a1"}),
            ("INSERT INTO ontology.term (tenant_id, ontology_ver, term_id, business_domain, name, aliases,"
             " entity_kind, description, track, governance_tier, owner_role, acl_tags, embedding,"
             " properties, valid_period, created_at) VALUES ('T_ACME', %(ver)s, 'term:metric:verify_orphan',"
             " 'operation_360', '验证孤儿指标', '{}', 'business_metric', '', 'authoritative',"
             " 'L3_AUTHORITATIVE', '', '{}', %(vec)s::vector, '{}', tstzrange('2026-01-01T00:00:00+00:00',"
             " 'infinity', '[)'), now())",
             {"ver": "O_demo_cverify-orphan_a1", "vec": _VEC384}),
        ],
    )

    # 4) 环：候选版本里 a→b、b→a 两条 derivation → DEFERRED 环触发器在 COMMIT 时拒绝。
    def concept(term: str) -> tuple[str, dict[str, Any]]:
        return (
            "INSERT INTO ontology.concept (tenant_id, ontology_ver, term_id, business_domain, entity_kind)"
            " VALUES ('T_ACME', %(ver)s, %(term)s, 'operation_360', 'domain_concept')",
            {"ver": "O_demo_cverify-cycle_a1", "term": term},
        )

    def term(term: str, label: str) -> tuple[str, dict[str, Any]]:
        return (
            "INSERT INTO ontology.term (tenant_id, ontology_ver, term_id, business_domain, name, aliases,"
            " entity_kind, description, track, governance_tier, owner_role, acl_tags, embedding, properties,"
            " valid_period, created_at) VALUES ('T_ACME', %(ver)s, %(term)s, 'operation_360', %(label)s,"
            " '{}', 'domain_concept', '', 'adaptive', 'L1_ADAPTIVE', '', '{}', %(vec)s::vector, '{}',"
            " tstzrange('2026-01-01T00:00:00+00:00', 'infinity', '[)'), now())",
            {"ver": "O_demo_cverify-cycle_a1", "term": term, "label": label, "vec": _VEC384},
        )

    def edge(rel: str, src: str, dst: str) -> tuple[str, dict[str, Any]]:
        return (
            f"INSERT INTO ontology.relation ({rel_cols}) VALUES ('T_ACME', %(ver)s, %(rel)s, %(src)s,"
            " %(dst)s, 'derivation', '验证边', 'adaptive', 'operation_360',"
            " tstzrange('2026-01-01T00:00:00+00:00', 'infinity', '[)'), now())",
            {"ver": "O_demo_cverify-cycle_a1", "rel": rel, "src": src, "dst": dst},
        )

    probes["cycle_trigger"] = scratch(
        "O_demo_cverify-cycle_a1",
        [
            ("INSERT INTO ontology.release (ontology_ver, status, release_bundle_id)"
             " VALUES (%(ver)s, 'candidate', NULL)", {"ver": "O_demo_cverify-cycle_a1"}),
            concept("term:concept:verify_a"),
            concept("term:concept:verify_b"),
            term("term:concept:verify_a", "验证概念A"),
            term("term:concept:verify_b", "验证概念B"),
            edge("rel:verify_edge_ab", "term:concept:verify_a", "term:concept:verify_b"),
            edge("rel:verify_edge_ba", "term:concept:verify_b", "term:concept:verify_a"),
        ],
    )

    # 5) 错误身份 / 审计不可篡改：全部预期 42501（权限拒绝）。
    for label, dsn, statement in (
        ("demo_app_reads_governance", settings.app_database_url, "SELECT count(*) FROM governance.issue"),
        ("demo_ontology_reads_governance", settings.ontology_database_url, "SELECT count(*) FROM governance.issue"),
        ("demo_probe_writes_fixture", settings.probe_database_url,
         "UPDATE probe_sources.dws_contract_summary SET contract_amt_cny = 0 WHERE 1=1"),
        ("governance_identity_tampering_audit", settings.governance_database_url,
         "UPDATE governance.issue_transition SET reason = '改写审计' WHERE issue_id = 'iss:manual_split_headcount' AND seq = 1"),
        ("governance_identity_deleting_audit", settings.governance_database_url,
         "DELETE FROM governance.decision WHERE issue_id = 'iss:manual_split_headcount'"),
        ("candidate_writer_reading_ledger", settings.candidate_database_url, "SELECT count(*) FROM governance.issue"),
    ):
        try:
            with _connect(dsn) as connection, connection.cursor() as cursor:
                cursor.execute(statement)
                connection.rollback()
            probes[label] = "READABLE_OR_WRITABLE"
        except Exception as error:
            probes[label] = f"DENIED({getattr(error, 'sqlstate', type(error).__name__)})"

    # 6) 在线读路径零感知：候选新增概念绝不出现在 current 版本下。
    with _connect(settings.candidate_database_url) as connection, connection.cursor() as cursor:
        cursor.execute(
            "SELECT count(*)::int AS n FROM ontology.term WHERE ontology_ver = 'O_demo'"
            " AND term_id IN ('term:metric:campaign_roi', 'term:metric:funnel_conversion_rate',"
            " 'term:object:org_zone', 'term:metric:headcount_active', 'term:object:lead')"
        )
        probes["candidate_concepts_in_live_version"] = cursor.fetchone()["n"]
        connection.rollback()

    denied = ("demo_app_reads_governance", "demo_ontology_reads_governance", "demo_probe_writes_fixture",
              "governance_identity_tampering_audit", "governance_identity_deleting_audit",
              "candidate_writer_reading_ledger")
    probes["ok"] = bool(
        all(probes[key].startswith("DENIED") for key in denied)
        and probes["writer_update_live_rows"] == 0
        and probes["authority_override_trigger"] == "42501"
        and probes["metric_binding_trigger"] == "42501"
        and probes["cycle_trigger"] == "42501"
        and probes["candidate_concepts_in_live_version"] == 0
    )
    return probes


def _rollback_residue(settings: Settings) -> dict[str, Any]:
    """守卫失败（⑨–⑫）与人工回滚（⑧）之后，候选版本必须零行残留。"""
    ledger, engine = _engine(settings)
    residue: dict[str, int] = {}
    for issue_id in ("iss:guard_missing_mapping", "iss:guard_authority_override",
                     "iss:guard_dependency_cycle", "iss:guard_temporal_window",
                     "iss:manual_hotfix_channel_alias"):
        record = ledger.fetch(issue_id)
        assert record is not None
        total = 0
        for attempt in range(1, record.budget + 1):
            ver = patch_mod.candidate_version(record.base_version, issue_id, attempt)
            total += sum(engine.count_candidate_rows(ver).values())
        residue[issue_id] = total
    return {"rows": residue, "ok": all(count == 0 for count in residue.values())}


def _evaluation_reports(settings: Settings, ledger: PostgresGovernanceLedger) -> dict[str, Any]:
    """凡走过 GATED 的工单必须留有 L1–L4 各一条评估；L4 记录钉死 harness/seed。"""
    per_issue: dict[str, list[str]] = {}
    for issue_id, state in EXPECTED_STATES.items():
        if state == "INCOMPLETE":
            continue
        record = ledger.fetch(issue_id)
        assert record is not None
        per_issue[issue_id] = sorted(row["level"] for row in record.evaluation)
    levels_ok = all(v == ["L1", "L2", "L3", "L4"] for v in per_issue.values()) and bool(per_issue)
    with _connect(settings.governance_database_url) as connection, connection.cursor() as cursor:
        cursor.execute(
            "SELECT count(*)::int AS total,"
            " count(*) FILTER (WHERE metrics::text LIKE %s AND metrics::text LIKE %s)::int AS pinned"
            " FROM governance.evaluation_report WHERE level = 'L4'",
            (f"%{HARNESS_ID}%", f"%{FIXED_SEED}%"),
        )
        row = cursor.fetchone() or {"total": 0, "pinned": 0}
        connection.rollback()
    return {
        "per_issue_levels": per_issue,
        "l4_reports": row["total"],
        "l4_pinned_harness_seed": row["pinned"],
        "ok": bool(levels_ok and row["total"] and row["pinned"] == row["total"]),
    }


def _business_snapshot(settings: Settings) -> dict[str, Any]:
    """业务投影按 ID 与内容双向可追溯：库内回读重算 vs 登记头 vs 种子重算三方一致。"""
    expected = snapshot_mod.build_projection(load_seed_document(settings.seed_file))
    try:
        with _connect(settings.governance_database_url) as connection, connection.cursor() as cursor:
            cursor.execute(
                "SELECT content_sha256, generator_version, seed FROM governance.business_snapshot"
                " WHERE snapshot_id = %s",
                (SNAPSHOT_ID,),
            )
            head = cursor.fetchone()
            cursor.execute(
                "SELECT contract_id, region, signed_year, amount_wan, caliber"
                " FROM governance.snap_contract WHERE snapshot_id = %s",
                (SNAPSHOT_ID,),
            )
            contracts = [
                [row["contract_id"], row["region"], int(row["signed_year"]),
                 f"{row['amount_wan']:.2f}", row["caliber"]]
                for row in cursor.fetchall()
            ]
            cursor.execute(
                "SELECT constraint_id, severity, COALESCE(mandatory_caliber, '') AS mandatory_caliber, rule"
                " FROM governance.snap_constraint WHERE snapshot_id = %s",
                (SNAPSHOT_ID,),
            )
            constraints = [
                [row["constraint_id"], row["severity"], row["mandatory_caliber"], row["rule"]]
                for row in cursor.fetchall()
            ]
    except Exception as error:
        return {"ok": False, "diagnostic": f"治理业务投影不可读: {type(error).__name__}: {str(error)[:160]}"}
    if head is None:
        return {"ok": False, "diagnostic": f"快照 {SNAPSHOT_ID} 缺失：需运行 governance-bootstrap 物化只读业务投影"}
    recomputed = snapshot_mod.canonical_sha256(sorted(contracts), sorted(constraints))
    ok = bool(
        head["content_sha256"] == expected["content_sha256"] == recomputed
        and sorted(contracts) == sorted(expected["contracts"])
        and sorted(constraints) == sorted(expected["constraints"])
        and int(head["seed"]) == FIXED_SEED
    )
    return {
        "snapshot_id": SNAPSHOT_ID,
        "generator_version": head["generator_version"],
        "rows": {"contracts": len(contracts), "constraints": len(constraints)},
        "seed_content_sha256": expected["content_sha256"],
        "stored_content_sha256": head["content_sha256"],
        "recomputed_content_sha256": recomputed,
        "diagnostic": "" if ok else "投影内容与版本化种子不一致（内容被改动或种子更新后未重跑 bootstrap）",
        "ok": ok,
    }


def verify(settings: Settings) -> dict[str, Any]:
    document = load_document(settings)
    ledger, _ = _engine(settings)
    protected, protected_broken = _protected_issues(ledger, document)
    states = {}
    for issue_id in EXPECTED_STATES:
        record = ledger.fetch(issue_id)
        states[issue_id] = record.state if record else "MISSING"
    mismatches = {
        k: {"expected": EXPECTED_STATES.get(k), "actual": v}
        for k, v in states.items()
        if k not in protected and EXPECTED_STATES.get(k) != v
    }
    ops_seen, ops_missing = _ops_coverage(ledger)
    guards = _guard_cases(ledger)
    retry = _retry_proof(ledger)
    idem = _idempotency_proof(settings, document)
    matrix = _decision_matrix(settings)
    probe = _probe_contract(settings)
    impact = _impact_agreement(settings)
    isolation = _isolation_probes(settings)
    residue = _rollback_residue(settings)
    reports = _evaluation_reports(settings, ledger)
    business_snapshot = _business_snapshot(settings)
    passed = bool(
        not mismatches
        and not protected_broken
        and not ops_missing
        and all(c["marker_present"] and c["state"] == "INCOMPLETE" for c in guards.values())
        and retry["ok"]
        and idem["ok"]
        and matrix["ok"]
        and probe["ok"]
        and impact["agree"]
        and isolation["ok"]
        and residue["ok"]
        and reports["ok"]
        and business_snapshot["ok"]
    )
    return {
        "states": states,
        "state_mismatches": mismatches,
        "protected_user_actions": sorted(protected),
        "protected_audit_broken": protected_broken,
        "ops_covered": ops_seen,
        "ops_missing": ops_missing,
        "guard_cases": guards,
        "retry_proof": retry,
        "idempotency_proof": idem,
        "decision_matrix": matrix,
        "probe_contract": probe,
        "impact_agreement": impact,
        "isolation_probes": isolation,
        "rollback_residue": residue,
        "evaluation_reports": reports,
        "business_snapshot": business_snapshot,
        "passed": passed,
    }
