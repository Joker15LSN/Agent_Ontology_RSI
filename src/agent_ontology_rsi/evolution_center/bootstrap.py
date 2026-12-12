"""受控离线入口：把版本化演化种子写进 PostgreSQL 两账本，并提供可复算核验。

GitOps 定义与运行态的分工在这里钉死：

* ``evolution.*`` 的候选/报告/门控运行是**证据**，重导入时文档字段更新、
  ``status`` 以运行态为准（实况重跑推进过状态机就不回滚）；
* ``versioncenter.release`` 是**运行时权重**，重导入只更新定义列（锚点、灰度题集、
  资产树），绝不覆盖 ``status/revision/weight_percent``——放量结果不因重跑种子而漂移；
* 种子自带的签批与审计行只在首次插入时落账（幂等），后续人工决策另起行；
* ``frozen.*`` 是**冻结业务投影**，freeze-once：已登记的 ``data_snapshot`` 内容随常规
  引导不可变，新预期靠显式登记新快照版本；篡改报 ``conflicts``、投影丢失只在内容与登记
  指纹/行数**完全相符**时原样重灌（``restored``），否则只报 ``unrecovered`` 保留登记，
  不给活表漂移后的新内容复用同一快照 ID（见 :func:`_materialize_frozen`）。

``verify`` 是验收的机器可复算面：GEPA 前沿、每个门控条目状态、预测核对与权重守恒
都从种子文档现算，与已落账的文档逐字段对比，不一致即非零退出。
"""

from __future__ import annotations

import json
import os
from typing import Any, Mapping

from ..runtime import Settings
from .gate import DeterministicReleaseGate, GateInputs, thresholds_from_document
from .ledger import PostgresEvolutionLedger, load_evolution_seed
from .pareto import build_pareto_evidence, pareto_front, pool_for_domain


def _connect(database_url: str) -> Any:
    import psycopg
    from psycopg.rows import dict_row

    if not database_url:
        raise RuntimeError("演化引导需要数据库身份（DATABASE_URL）")
    return psycopg.connect(database_url, connect_timeout=5, row_factory=dict_row)


def _j(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False)


def patch_asset_texts(settings: Settings, candidate: Mapping[str, Any]) -> dict[str, tuple[str, str]]:
    """补丁组件的（基线文本, 候选文本)：膨胀率用真实资产文件实测，不读声明值。"""
    texts: dict[str, tuple[str, str]] = {}
    for op in candidate.get("ace_delta") or []:
        component = str(op.get("component") or "")
        path = str(op.get("path") or "")
        if not component or not path:
            continue
        before_file = settings.harness_assets_dir / path
        after_file = settings.harness_assets_v2_dir / path
        if not before_file.exists():
            continue
        before = before_file.read_text(encoding="utf-8")
        if after_file.exists():
            after = after_file.read_text(encoding="utf-8")
        else:
            after = str(op.get("content") or before)
        texts[component] = (before, after)
    return texts


def recompute(
    settings: Settings,
    seed_document: Mapping[str, Any],
    candidate: Mapping[str, Any],
    *,
    joint: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """用与验收同一套算法从种子重算 GEPA 证据与双层门控。

    ``joint`` 是迭代 7 的联合证据投影（counterfactual 运行落账的 gate 块）：默认不传，
    种子候选的门控条目因此仍为 ``not_run``，重算与落账保持可比。
    """
    pool = [dict(row) for row in seed_document.get("candidate_pool") or []]
    thresholds = thresholds_from_document(seed_document)
    reports = [
        dict(row)
        for row in seed_document.get("paired_reports") or []
        if row.get("candidate_id") in (None, candidate.get("id"))
    ]
    # 活跃基线与实况复验的取法同 cli 门控分支：重算只认种子文档自己声明的稳定发布，
    # 未做实况验证的候选（seeded-paired-evidence）仍按声明核对预测，保证 verify 幂等。
    stable = next(
        (row for row in seed_document.get("releases") or [] if str(row.get("status") or "") == "stable"),
        None,
    )
    actual = candidate.get("actual") or {}
    inputs = GateInputs(
        candidate=dict(candidate),
        reports=reports,
        thresholds=thresholds,
        asset_texts=patch_asset_texts(settings, candidate),
        compatibility=dict(candidate.get("compatibility") or {}),
        active_baseline=(
            {"release_id": str(stable.get("id") or ""), "harness_version": str(stable.get("harness_version") or "")}
            if stable
            else None
        ),
        live_replay=actual if actual.get("status") == "live-replay-verified" else None,
        joint=joint,
    )
    outcome = DeterministicReleaseGate(thresholds).evaluate(inputs)
    pareto = build_pareto_evidence(
        pool,
        list(candidate.get("domains") or []),
        self_id=str(candidate.get("id") or ""),
        parents=list((candidate.get("lineage") or {}).get("parents") or []),
        lineage=dict(candidate.get("lineage") or {}),
        seed=int(candidate.get("seed") or 0),
    )
    return {"gate": outcome.as_row(), "pareto": pareto}


# ---------------------------------------------------------------------------
# 写入面
# ---------------------------------------------------------------------------
def bootstrap(settings: Settings) -> dict[str, Any]:
    seed = load_evolution_seed(settings)
    counts: dict[str, Any] = {}
    with _connect(settings.database_url) as connection:
        counts["bundles"] = _upsert_bundles(connection, seed)
        counts["candidates"] = _upsert_candidates(connection, seed)
        counts["reports"] = _upsert_reports(connection, seed)
        counts["gate_runs"] = _upsert_gate_runs(connection, seed)
        stage = os.getenv("DEMO_RELEASE_STAGE", "canary")
        if stage not in {"canary", "before_canary"}:
            raise ValueError(f"Unknown DEMO_RELEASE_STAGE: {stage}")
        releases = seed.releases
        if stage == "before_canary":
            from ..scheduler.seed import before_canary, load_scheduler_seed

            binding = load_scheduler_seed(settings).release_binding
            releases = before_canary(releases, binding)
            connection.execute(
                "INSERT INTO scheduler.setting (key, value, updated_at) VALUES ('release_binding', %s, now()) "
                "ON CONFLICT (key) DO NOTHING", (_j(binding),),
            )
        counts["releases"], counts["seeded_decisions"] = _materialize_releases(connection, releases)
        counts["frozen_snapshots"] = _materialize_frozen(connection)
    return counts


FROZEN_TABLES = {
    "frozen.demo_contract": "app.demo_contract",
    "frozen.headcount_fact": "harness.headcount_fact",
}


def _frozen_digest(connection: Any, table: str, snapshot: str | None) -> tuple[str, int]:
    """表内容指纹（快照维度去掉 data_snapshot 列，保证与活表同源可比）+ 行数。"""
    if snapshot is None:
        row = connection.execute(
            "SELECT coalesce(md5(string_agg(to_jsonb(t)::text, '|' ORDER BY to_jsonb(t)::text)), '') AS digest,"
            f" count(*) AS total FROM {table} t"
        ).fetchone()
    else:
        row = connection.execute(
            "SELECT coalesce(md5(string_agg((to_jsonb(t) - 'data_snapshot')::text, '|'"
            " ORDER BY (to_jsonb(t) - 'data_snapshot')::text)), '') AS digest, count(*) AS total"
            f" FROM {table} t WHERE data_snapshot = %(snapshot)s",
            {"snapshot": snapshot},
        ).fetchone()
    return str(row["digest"]), int(row["total"])


def _frozen_state(connection: Any, snapshot: str, target: str, source: str) -> dict[str, Any]:
    """一份 (快照, 投影表) 的取证读数：冻结侧、登记侧与活表侧的指纹/行数。"""
    frozen_digest, frozen_count = _frozen_digest(connection, target, snapshot)
    manifest = connection.execute(
        "SELECT content_digest, row_count FROM frozen.snapshot_manifest"
        " WHERE data_snapshot = %(snapshot)s AND table_name = %(table)s",
        {"snapshot": snapshot, "table": target},
    ).fetchone()
    live_digest, live_count = _frozen_digest(connection, source, None)
    return {
        "frozen_digest": frozen_digest, "frozen_count": frozen_count,
        "manifest_digest": str(manifest["content_digest"]) if manifest else None,
        "manifest_count": int(manifest["row_count"]) if manifest else None,
        "live_digest": live_digest, "live_count": live_count,
    }


def _frozen_action(state: Mapping[str, Any]) -> tuple[str, list[str]]:
    """纯判定：读数 → (动作, 附记)。

    改写窗口只有两种：**未登记快照首冻**与**登记内容原样可恢复**。已登记快照的投影丢失
    时，只有活表内容与登记指纹＋行数精确相符才允许原样重灌（同一份数据，登记身份不变）；
    活表一旦走远就不能以同一快照 ID 重冻新内容——那等于让旧证据跟着活表漂走
    （t06-c04 复现的正是这一步）。新内容靠显式登记新的 ``data_snapshot`` 首冻。
    """
    if state["manifest_digest"] is None:
        # 无登记（指纹表上线前的旧投影或有行无账）：空表首冻，有行只补登记
        return ("freeze", []) if state["frozen_count"] == 0 else ("adopt", [])
    if state["frozen_count"] == 0:
        if (state["live_digest"], state["live_count"]) == (state["manifest_digest"], state["manifest_count"]):
            return "restore", []
        return "unrecovered", ["content_mismatch"]
    notes: list[str] = []
    if state["manifest_digest"] != state["frozen_digest"]:
        notes.append("conflict")  # 冻结行被绕过引导直改：报审计，不自愈
    if state["live_digest"] != state["frozen_digest"]:
        notes.append("drift")  # 活表继续演化：只报告，绝不反向覆盖已冻结证据
    return "keep", notes


def _register_frozen(connection: Any, snapshot: str, target: str) -> None:
    digest, total = _frozen_digest(connection, target, snapshot)
    connection.execute(
        """
        INSERT INTO frozen.snapshot_manifest (data_snapshot, table_name, row_count, content_digest, frozen_at)
        VALUES (%(snapshot)s, %(table)s, %(total)s, %(digest)s, now())
        ON CONFLICT (data_snapshot, table_name) DO UPDATE SET
            row_count = EXCLUDED.row_count, content_digest = EXCLUDED.content_digest, frozen_at = now()
        """,
        {"snapshot": snapshot, "table": target, "total": total, "digest": digest},
    )


def _copy_frozen(connection: Any, target: str, source: str, snapshot: str) -> None:
    """只重灌该快照的投影行（旧行本就为空或丢失，其它快照绝不触碰）。"""
    connection.execute(f"DELETE FROM {target} WHERE data_snapshot = %(snapshot)s", {"snapshot": snapshot})
    connection.execute(f"INSERT INTO {target} SELECT %(snapshot)s, s.* FROM {source} s", {"snapshot": snapshot})


def _freeze(connection: Any, target: str, source: str, snapshot: str) -> None:
    """首冻：重灌投影并登记内容指纹。"""
    _copy_frozen(connection, target, source, snapshot)
    _register_frozen(connection, snapshot, target)


def _materialize_frozen(connection: Any) -> dict[str, Any]:
    """**freeze-once**：已登记的 ``data_snapshot`` 内容随常规引导不可变（T06 三/四轮阻塞）。

    实况配对复验只读 ``frozen`` 投影，投影的可信度靠这份生命周期约束撑着：

    * 未登记过的快照 ID → 从活表首冻并登记内容指纹（新预期 = 发布包锚点**显式登记**
      新的 ``data_snapshot``，下一次引导冻结它，旧快照不动）；
    * 已登记且投影行还在 → 一行不改；活表此后被业务写花就让它花——报 ``drift``
      （活表与冻结口径分叉）供人知悉，绝不反向覆盖证据；
    * 冻结行被绕过引导直改（内容与登记指纹不符）→ 报 ``conflicts``，不自愈，
      指纹差在 ``frozen.snapshot_manifest`` 里留审计；
    * 登记过但投影行丢失，且活表内容与登记指纹＋行数**精确相符** → 原样重灌，登记身份
      （指纹/行数/时间）一字不改，记 ``restored``；
    * 投影丢失但活表已经走远 → 报 ``unrecovered``（附 ``content_mismatch`` 点名到
      快照×投影表），**保留原登记、一行不写**，该快照的复验继续被拦着。
      要拿新内容做复验，只能显式登记新的 ``data_snapshot`` 首冻，或从可信备份还原原内容。
    """
    rows = connection.execute(
        "SELECT DISTINCT data_snapshot FROM app.release_bundle WHERE data_snapshot IS NOT NULL"
    ).fetchall()
    snapshots = sorted({str(row["data_snapshot"]) for row in rows})
    stats: dict[str, Any] = {
        "snapshots": len(snapshots), "materialized": 0, "kept": 0,
        "restored": 0, "unrecovered": 0, "conflicts": 0, "drift": 0, "content_mismatch": 0,
    }
    conflicts: list[str] = []
    unrecovered: list[str] = []
    for snapshot in snapshots:
        for target, source in FROZEN_TABLES.items():
            state = _frozen_state(connection, snapshot, target, source)
            action, notes = _frozen_action(state)
            if action == "freeze":
                _freeze(connection, target, source, snapshot)
                stats["materialized"] += 1
            elif action == "restore":
                _copy_frozen(connection, target, source, snapshot)
                stats["restored"] += 1
            elif action == "adopt":
                _register_frozen(connection, snapshot, target)
                stats["kept"] += 1
            else:
                stats["kept" if action == "keep" else "unrecovered"] += 1
            for note in notes:
                stats["conflicts" if note == "conflict" else note] += 1
                if note == "conflict":
                    conflicts.append(f"{snapshot}/{target}")
                elif note == "content_mismatch":
                    unrecovered.append(f"{snapshot}/{target}")
    if conflicts:
        stats["conflict_detail"] = conflicts
    if unrecovered:
        stats["unrecovered_detail"] = unrecovered
    return stats


def _upsert_bundles(connection: Any, seed: Any) -> int:
    """候选发布包锚点入 ``app.release_bundle``：在线只读绑定发布包，D01 链路不变。"""
    statement = """
        INSERT INTO app.release_bundle (
            release_bundle_id, ontology_version, harness_version, model_version,
            retrieval_index_version, tool_registry_version, data_snapshot,
            evaluation_version, user_scope_hash
        )
        VALUES (
            %(release_bundle_id)s, %(ontology_version)s, %(harness_version)s, %(model_version)s,
            %(retrieval_index_version)s, %(tool_registry_version)s, %(data_snapshot)s,
            %(evaluation_version)s, %(user_scope_hash)s
        )
        ON CONFLICT (release_bundle_id) DO UPDATE SET
            ontology_version = EXCLUDED.ontology_version,
            harness_version = EXCLUDED.harness_version,
            model_version = EXCLUDED.model_version,
            retrieval_index_version = EXCLUDED.retrieval_index_version,
            tool_registry_version = EXCLUDED.tool_registry_version,
            data_snapshot = EXCLUDED.data_snapshot,
            evaluation_version = EXCLUDED.evaluation_version,
            user_scope_hash = EXCLUDED.user_scope_hash
    """
    rows = []
    for bundle in seed.raw.get("release_bundles") or []:
        anchor_keys = (
            "ontology_version", "harness_version", "model_version", "retrieval_index_version",
            "tool_registry_version", "data_snapshot", "evaluation_version", "user_scope_hash",
        )
        row = {"release_bundle_id": bundle["release_bundle_id"]}
        for key in anchor_keys:
            row[key] = bundle.get(key)
        rows.append(row)
    for row in rows:
        connection.execute(statement, row)
    return len(rows)


def _upsert_candidates(connection: Any, seed: Any) -> int:
    """定义列随种子刷新，运行态两列以库为准：``status`` 与实况重跑的 ``actual``。"""
    existing = {
        str(row["candidate_id"]): dict(row["document"])
        for row in connection.execute("SELECT candidate_id, document FROM evolution.candidate").fetchall()
    }
    statement = """
        INSERT INTO evolution.candidate (candidate_id, status, document)
        VALUES (%(id)s, %(status)s, %(document)s)
        ON CONFLICT (candidate_id) DO UPDATE SET status = EXCLUDED.status, document = EXCLUDED.document
    """
    for row in seed.candidates:
        document = dict(row)
        prior = existing.get(str(row["id"]))
        if prior is not None:
            document["status"] = str(prior.get("status") or document.get("status"))
            if prior.get("actual"):
                document["actual"] = prior["actual"]
        connection.execute(
            statement,
            {"id": str(row["id"]), "status": str(document.get("status") or "proposed"), "document": _j(document)},
        )
    return len(seed.candidates)


def _upsert_reports(connection: Any, seed: Any) -> int:
    statement = """
        INSERT INTO evolution.report (report_id, candidate_id, side, set_key, document)
        VALUES (%(id)s, %(candidate_id)s, %(side)s, %(set_key)s, %(document)s)
        ON CONFLICT (report_id) DO UPDATE SET document = EXCLUDED.document
    """
    for row in seed.reports:
        connection.execute(
            statement,
            {
                "id": str(row["id"]),
                "candidate_id": row.get("candidate_id"),
                "side": str(row["side"]),
                "set_key": str(row["set_key"]),
                "document": _j(row),
            },
        )
    return len(seed.reports)


def _upsert_gate_runs(connection: Any, seed: Any) -> int:
    statement = """
        INSERT INTO evolution.gate_run (id, candidate_id, status, document)
        VALUES (%(id)s, %(candidate_id)s, %(status)s, %(document)s)
        ON CONFLICT (id) DO UPDATE SET status = EXCLUDED.status, document = EXCLUDED.document
    """
    for row in seed.gate_runs:
        connection.execute(
            statement,
            {
                "id": str(row["id"]),
                "candidate_id": str(row["candidate_id"]),
                "status": str(row.get("status") or "reject"),
                "document": _j(row),
            },
        )
    return len(seed.gate_runs)


def _materialize_releases(connection: Any, releases: list[dict[str, Any]]) -> tuple[int, int]:
    """定义列可刷新，运行三列（status/revision/weight_percent）以库为准；决策仅首插。"""
    definition = """
        INSERT INTO versioncenter.release (
            release_id, title, status, revision, weight_percent, risk_tier, candidate_id,
            baseline_release_id, assets_dir, assets_version, harness_version, canary_questions,
            anchors, compatibility, approvals
        )
        VALUES (
            %(id)s, %(title)s, %(status)s, %(revision)s, %(weight)s, %(risk)s, %(candidate)s,
            %(baseline)s, %(assets_dir)s, %(assets_version)s, %(harness_version)s, %(canary)s,
            %(anchors)s, %(compatibility)s, %(approvals)s
        )
        ON CONFLICT (release_id) DO UPDATE SET
            title = EXCLUDED.title,
            risk_tier = EXCLUDED.risk_tier,
            candidate_id = EXCLUDED.candidate_id,
            baseline_release_id = EXCLUDED.baseline_release_id,
            assets_dir = EXCLUDED.assets_dir,
            assets_version = EXCLUDED.assets_version,
            harness_version = EXCLUDED.harness_version,
            canary_questions = EXCLUDED.canary_questions,
            anchors = EXCLUDED.anchors,
            compatibility = EXCLUDED.compatibility
    """
    inserted_decisions = 0
    for row in releases:
        connection.execute(
            definition,
            {
                "id": str(row["id"]),
                "title": str(row.get("title") or row["id"]),
                "status": str(row.get("status") or "draft"),
                "revision": int(row.get("revision") or 0),
                "weight": int(row.get("weight_percent") or 0),
                "risk": str(row.get("risk_tier") or "L2"),
                "candidate": row.get("candidate_id"),
                "baseline": row.get("baseline_release_id"),
                "assets_dir": str(row.get("assets_dir") or ""),
                "assets_version": str(row.get("assets_version") or ""),
                "harness_version": str(row.get("harness_version") or ""),
                "canary": list(row.get("canary_questions") or []),
                "anchors": _j(row.get("anchors") or {}),
                "compatibility": _j(row.get("compatibility") or {}),
                "approvals": _j(row.get("approvals") or []),
            },
        )
        existing = connection.execute(
            "SELECT count(*) AS total FROM versioncenter.release_decision WHERE release_id = %(id)s",
            {"id": str(row["id"])},
        ).fetchone()
        if int(existing["total"]) > 0:
            continue
        for entry in row.get("seeded_decisions") or []:
            document = {**entry, "release_id": str(row["id"])}
            connection.execute(
                """
                INSERT INTO versioncenter.release_decision (id, release_id, action, idempotency_key, document)
                VALUES (%(id)s, %(release_id)s, %(action)s, %(key)s, %(document)s)
                ON CONFLICT (release_id, idempotency_key) DO NOTHING
                """,
                {
                    "id": str(entry["id"]),
                    "release_id": str(row["id"]),
                    "action": str(entry.get("action") or "seeded"),
                    "key": str(entry.get("idempotency_key") or entry["id"]),
                    "document": _j(document),
                },
            )
            connection.execute(
                """
                INSERT INTO versioncenter.release_audit (id, release_id, action, document)
                VALUES (%(id)s, %(release_id)s, %(action)s, %(document)s)
                ON CONFLICT (id) DO NOTHING
                """,
                {"id": f"aud_seed_{entry['id']}", "release_id": str(row["id"]), "action": str(entry.get("action") or "seeded"), "document": _j(document)},
            )
            inserted_decisions += 1
    return len(releases), inserted_decisions


# ---------------------------------------------------------------------------
# 核验面
# ---------------------------------------------------------------------------
def frozen_integrity(settings: Settings) -> dict[str, Any]:
    """只读审计：每个声明快照的冻结投影都应已登记且指纹相符——不符即证据可疑。

    与引导共用同一份状态判定（:func:`_frozen_action`），但绝不写库：drift（活表继续
    演化）是常态、不算问题；未冻结/未登记/冻结行被直改（conflict）/投影行丢失（restore
    待重灌或 unrecovered 拿不回原内容）都会点名到快照×投影表，供 ``evolution-verify``
    的非零退出捕获。
    """
    problems: list[str] = []
    with _connect(settings.database_url) as connection:
        rows = connection.execute(
            "SELECT DISTINCT data_snapshot FROM app.release_bundle WHERE data_snapshot IS NOT NULL"
        ).fetchall()
        for snapshot in sorted({str(row["data_snapshot"]) for row in rows}):
            for target in FROZEN_TABLES:
                action, notes = _frozen_action(_frozen_state(connection, snapshot, target, FROZEN_TABLES[target]))
                if action != "keep" or "conflict" in notes:
                    problems.append(f"{snapshot}/{target}: {action}" + (" +conflict" if "conflict" in notes else ""))
    return {"check": "frozen-projection-integrity", "ok": not problems, "problems": problems}


def verify(settings: Settings) -> dict[str, Any]:
    """重算-对比：GEPA 前沿成员、门控逐条目状态、权重守恒、灰度题集登记。"""
    seed = load_evolution_seed(settings)
    checks: list[dict[str, Any]] = []
    ok = True

    pool = seed.pool
    for candidate in seed.candidates:
        recomputed = recompute(settings, seed.raw, candidate)
        seeded_run = next((row for row in seed.gate_runs if row.get("candidate_id") == candidate["id"]), None)
        item_status = {str(row["id"]): str(row["status"]) for row in recomputed["gate"]["items"]}
        mismatches: list[str] = []
        if seeded_run is None:
            mismatches.append("种子未登记该候选的门控运行")
        else:
            for item in seeded_run.get("items") or []:
                if item_status.get(str(item["id"])) != str(item["status"]):
                    mismatches.append(f"{item['id']}: 落账 {item['status']} vs 重算 {item_status.get(str(item['id']))}")
            if str(seeded_run.get("status")) != str(recomputed["gate"]["status"]):
                mismatches.append(f"整体: 落账 {seeded_run.get('status')} vs 重算 {recomputed['gate']['status']}")
        for domain in candidate.get("domains") or []:
            rows = pool_for_domain(pool, domain)
            if rows:
                front = pareto_front(rows)
                for member in front:
                    if member not in {row["candidate_id"] for row in recomputed["pareto"]["domains"].get(domain, []) if row["non_dominated"]}:
                        mismatches.append(f"{domain} 前沿成员 {member} 未出现在重算证据")
        checks.append({"check": f"candidate:{candidate['id']}", "ok": not mismatches, "mismatches": mismatches})
        ok = ok and not mismatches

    weights = [row for row in seed.releases if str(row.get("status")) in ("stable", "canary")]
    total = sum(int(row.get("weight_percent") or 0) for row in weights)
    invariant = {"check": "release-weight-sum", "ok": total == 100, "total_weight": total, "rows": [f"{r['id']}={r.get('weight_percent')}" for r in weights]}
    checks.append(invariant)
    ok = ok and bool(invariant["ok"])

    if settings.store_backend == "postgres" and settings.database_url:
        ledger = PostgresEvolutionLedger(settings.database_url, pool=pool, writer=False)
        stored_ids = sorted(str(row["id"]) for row in ledger.candidates())
        seed_ids = sorted(str(row["id"]) for row in seed.candidates)
        stored = {"check": "ledger-seed-consistency", "ok": stored_ids == seed_ids, "ledger": stored_ids, "seed": seed_ids}
        checks.append(stored)
        ok = ok and bool(stored["ok"])
        frozen = frozen_integrity(settings)
        checks.append(frozen)
        ok = ok and bool(frozen["ok"])
    return {"ok": ok, "checks": checks, "thresholds_version": thresholds_from_document(seed.raw).thresholds_version}


__all__ = ["FROZEN_TABLES", "bootstrap", "frozen_integrity", "patch_asset_texts", "recompute", "verify"]
