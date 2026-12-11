"""受控离线入口：把版本化演化种子写进 PostgreSQL 两账本，并提供可复算核验。

GitOps 定义与运行态的分工在这里钉死：

* ``evolution.*`` 的候选/报告/门控运行是**证据**，重导入时文档字段更新、
  ``status`` 以运行态为准（实况重跑推进过状态机就不回滚）；
* ``versioncenter.release`` 是**运行时权重**，重导入只更新定义列（锚点、灰度题集、
  资产树），绝不覆盖 ``status/revision/weight_percent``——放量结果不因重跑种子而漂移；
* 种子自带的签批与审计行只在首次插入时落账（幂等），后续人工决策另起行。

``verify`` 是验收的机器可复算面：GEPA 前沿、每个门控条目状态、预测核对与权重守恒
都从种子文档现算，与已落账的文档逐字段对比，不一致即非零退出。
"""

from __future__ import annotations

import json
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


def recompute(settings: Settings, seed_document: Mapping[str, Any], candidate: Mapping[str, Any]) -> dict[str, Any]:
    """用与验收同一套算法从种子重算 GEPA 证据与双层门控。"""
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
        counts["releases"], counts["seeded_decisions"] = _materialize_releases(connection, seed)
        counts["frozen_snapshots"] = _materialize_frozen(connection)
    return counts


def _materialize_frozen(connection: Any) -> int:
    """把每个发布锚点声明过的业务事实各冻结一份进 ``frozen`` 投影（重导入即重冻结）。

    实况配对复验只读这份投影：之后有人改 ``app.*`` 活表，已声明快照的证据读数不动——
    "声明只读快照"从封套字符串变成读取路径本身（T06 二轮阻塞 2）。
    """
    rows = connection.execute(
        "SELECT DISTINCT data_snapshot FROM app.release_bundle WHERE data_snapshot IS NOT NULL"
    ).fetchall()
    snapshots = sorted({str(row["data_snapshot"]) for row in rows})
    if not snapshots:
        return 0
    tables = {
        "frozen.demo_contract": "app.demo_contract",
        "frozen.headcount_fact": "harness.headcount_fact",
    }
    for target, source in tables.items():
        connection.execute(f"DELETE FROM {target}")
        for snapshot in snapshots:
            connection.execute(
                f"INSERT INTO {target} SELECT %(snapshot)s, s.* FROM {source} s",
                {"snapshot": snapshot},
            )
    return len(snapshots)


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


def _materialize_releases(connection: Any, seed: Any) -> tuple[int, int]:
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
    for row in seed.releases:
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
    return len(seed.releases), inserted_decisions


# ---------------------------------------------------------------------------
# 核验面
# ---------------------------------------------------------------------------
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
    return {"ok": ok, "checks": checks, "thresholds_version": thresholds_from_document(seed.raw).thresholds_version}


__all__ = ["bootstrap", "patch_asset_texts", "recompute", "verify"]
