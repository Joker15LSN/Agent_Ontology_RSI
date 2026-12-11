"""八阶段候选事务引擎：从事件到门控，全部走同一个确定性状态机。

职责边界（对 :mod:`.ledger` / :mod:`.patch` / :mod:`.validate` / :mod:`.impact` /
:mod:`.probe` / :mod:`.evaluation` 各模块的唯一编排点）：

- ``drive``：把一个工单沿 §2.3 状态机推到需要人工介入或终止为止；
- 每次 PATCH_PROPOSED 用一份提案（proposals[attempts]），先在内存候选图上一次
  确定性校验，再进 PostgreSQL 候选事务物化——**同一事务**里 PG 约束/触发器是第二
  道闸，任何违例整笔 ROLLBACK，`ontology_ver` 前缀隔离保证在线读路径零感知；
- 预算（``budget``/``attempts``）在预算内失败回 GAP_ANALYZED 重试，耗尽进
  INCOMPLETE；门控通过按等级分叉：L1 自动 PUBLISHED，L2/L3 → PENDING_APPROVAL；
- ``rollback``：已发布候选可整版退役（运行时切换归 D06，这里退役的是候选资产）。

离线身份：引擎连接走 `demo_candidate_writer` / `demo_governance`，与页面身份
`demo_app`、在线只读身份 `demo_ontology` 完全独立——正常订单与指标读数通道不变。
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from . import evaluation as eval_mod
from . import impact as impact_mod
from . import patch as patch_mod
from . import probe as probe_mod
from . import validate as validate_mod
from .contracts import (
    GuardViolation,
    IssueRecord,
    InvalidPatch,
    parse_patch,
)
from ..ontology.contracts import Scope, Slice

CANDIDATE_RELEASE_STATUS = "candidate"


def _json_default(value: Any) -> str:
    if isinstance(value, datetime):
        return value.isoformat()
    return str(value)


@dataclass
class GovernanceEngine:
    ledger: Any
    settings: Any
    reader: Any = None  # 本体只读面（build_reader 产物），测试可注入内存孪生

    # ------------------------------------------------------------------ #
    # 时钟与授权锚点
    # ------------------------------------------------------------------ #
    def now(self) -> datetime:
        from ..runtime import clock_now

        return clock_now(self.settings)

    def harness_scope(self, issue: IssueRecord, ontology_ver: str, domains: tuple[str, ...]) -> Scope:
        """服务端为评估器自建的读取 Scope——身份/租户/域永不来自请求体。"""
        moment = self.now()
        return Scope(
            subject="governance-harness",
            role="governance-engine",
            tenant_id=issue.tenant_id,
            domains=domains,
            ontology_ver=ontology_ver,
            slice=Slice(as_of=moment, known_at=moment),
        )

    # ------------------------------------------------------------------ #
    # 基础行读写（候选物化的存储适配器）
    # ------------------------------------------------------------------ #
    def _writer(self):
        import psycopg
        from psycopg.rows import dict_row

        return psycopg.connect(self.settings.candidate_database_url, row_factory=dict_row)

    def load_base_rows(self, tenant_id: str, base_version: str) -> list[tuple[str, list[dict[str, Any]]]]:
        with self._writer() as connection, connection.cursor() as cursor:
            cursor.execute(
                "SELECT tenant_id, ontology_ver, term_id, business_domain, name, aliases, entity_kind,"
                " description, track, governance_tier, owner_role, acl_tags, embedding::text AS embedding,"
                " properties, lower(valid_period) AS valid_from, CASE WHEN upper(valid_period) = 'infinity' THEN NULL ELSE upper(valid_period) END AS valid_to,"
                " created_at, expired_at FROM ontology.term"
                " WHERE tenant_id = %s AND ontology_ver = %s ORDER BY term_id, track",
                (tenant_id, base_version),
            )
            terms = [_term_row(row) for row in cursor.fetchall()]
            cursor.execute(
                "SELECT tenant_id, ontology_ver, relation_id, source_id, target_id, relation_type, label,"
                " track, business_domain, properties, evidence_ids, acl_tags, lower(valid_period) AS valid_from,"
                " CASE WHEN upper(valid_period) = 'infinity' THEN NULL ELSE upper(valid_period) END AS valid_to, created_at, expired_at FROM ontology.relation"
                " WHERE tenant_id = %s AND ontology_ver = %s ORDER BY relation_id",
                (tenant_id, base_version),
            )
            relations = [_edge_row(row) for row in cursor.fetchall()]
            cursor.execute(
                "SELECT tenant_id, ontology_ver, mapping_id, term_id, business_domain, source_type,"
                " physical_ref, aggregation_expr, join_paths, grain, priority, title, description, track,"
                " evidence_ids, acl_tags, schema_profile, lower(valid_period) AS valid_from,"
                " CASE WHEN upper(valid_period) = 'infinity' THEN NULL ELSE upper(valid_period) END AS valid_to, created_at, expired_at FROM ontology.mapping"
                " WHERE tenant_id = %s AND ontology_ver = %s ORDER BY mapping_id",
                (tenant_id, base_version),
            )
            mappings = [_edge_row(row) for row in cursor.fetchall()]
            cursor.execute(
                "SELECT tenant_id, ontology_ver, constraint_id, business_domain, target_ids, constraint_type,"
                " natural_language_rule, executable_predicate, severity, priority, title, description, track,"
                " evidence_ids, acl_tags, lower(valid_period) AS valid_from, CASE WHEN upper(valid_period) = 'infinity' THEN NULL ELSE upper(valid_period) END AS valid_to,"
                " created_at, expired_at FROM ontology.constraint_rule"
                " WHERE tenant_id = %s AND ontology_ver = %s ORDER BY constraint_id",
                (tenant_id, base_version),
            )
            constraints = [_edge_row(row) for row in cursor.fetchall()]
            cursor.execute(
                "SELECT tenant_id, ontology_ver, evidence_id, business_domain, target_ids, evidence_type,"
                " title, description, source_uri, probe_query, observed_sample, verified_at, ttl_days,"
                " verifier, acl_tags, lower(valid_period) AS valid_from, CASE WHEN upper(valid_period) = 'infinity' THEN NULL ELSE upper(valid_period) END AS valid_to,"
                " created_at, expired_at FROM ontology.evidence"
                " WHERE tenant_id = %s AND ontology_ver = %s ORDER BY evidence_id",
                (tenant_id, base_version),
            )
            evidences = [_edge_row(row) for row in cursor.fetchall()]
        return [
            ("term", terms),
            ("relation", relations),
            ("mapping", mappings),
            ("constraint_rule", constraints),
            ("evidence", evidences),
        ]

    def discard_candidate(self, candidate_ver: str) -> None:
        """整版退役候选：六张内容表 + release 锚点，一条事务内清空。"""
        with self._writer() as connection, connection.cursor() as cursor:
            for table in ("evidence", "constraint_rule", "mapping", "relation", "term", "concept"):
                cursor.execute(f"DELETE FROM ontology.{table} WHERE ontology_ver = %s", (candidate_ver,))
            cursor.execute(
                "DELETE FROM ontology.release WHERE ontology_ver = %s AND status = %s",
                (candidate_ver, CANDIDATE_RELEASE_STATUS),
            )

    def count_candidate_rows(self, candidate_ver: str) -> dict[str, int]:
        with self._writer() as connection, connection.cursor() as cursor:
            counts: dict[str, int] = {}
            for table in ("concept", "term", "relation", "mapping", "constraint_rule", "evidence"):
                cursor.execute(f"SELECT count(*)::int AS n FROM ontology.{table} WHERE ontology_ver = %s", (candidate_ver,))
                counts[table] = cursor.fetchone()["n"]
            return counts

    def materialize(self, graph: patch_mod.CandidateGraph, *, source_track: str) -> None:
        """候选事务：一个 BEGIN…COMMIT 写完全部行；PG 第二道闸违例即整笔回滚。"""
        import psycopg

        from ..ontology.postgres import embedding_literal

        def period(row: dict[str, Any]) -> str:
            lower = row["valid_from"].isoformat()
            upper = row["valid_to"].isoformat() if row["valid_to"] not in (None, datetime.max.replace(tzinfo=row["valid_from"].tzinfo)) else "infinity"
            return f"[{lower},{upper})"

        try:
            with self._writer() as connection, connection.cursor() as cursor:
                cursor.execute("SELECT set_config('app.governance_source_track', %s, true)", (source_track,))
                cursor.execute("SELECT set_config('app.ontology_tenant', %s, true)", (graph.tenant_id,))
                cursor.execute(
                    "SELECT set_config('app.ontology_domains', %s, true)",
                    (",".join(sorted({row["business_domain"] for row in graph.terms})),),
                )
                cursor.execute("DELETE FROM ontology.release WHERE ontology_ver = %s", (graph.candidate_ver,))
                for table in ("evidence", "constraint_rule", "mapping", "relation", "term", "concept"):
                    cursor.execute(f"DELETE FROM ontology.{table} WHERE ontology_ver = %s", (graph.candidate_ver,))
                cursor.execute(
                    "INSERT INTO ontology.release (ontology_ver, status, release_bundle_id) VALUES (%s, %s, NULL)",
                    (graph.candidate_ver, CANDIDATE_RELEASE_STATUS),
                )
                for table, rows in patch_mod.candidate_table_rows(graph):
                    if not rows:
                        continue
                    if table == "concept":
                        cursor.executemany(
                            "INSERT INTO ontology.concept (tenant_id, ontology_ver, term_id, business_domain,"
                            " entity_kind) VALUES (%(tenant_id)s, %(ontology_ver)s, %(term_id)s,"
                            " %(business_domain)s, %(entity_kind)s)",
                            rows,
                        )
                    elif table == "term":
                        cursor.executemany(
                            "INSERT INTO ontology.term (tenant_id, ontology_ver, term_id, business_domain, name,"
                            " aliases, entity_kind, description, track, governance_tier, owner_role, acl_tags,"
                            " embedding, properties, valid_period, created_at, expired_at) VALUES"
                            " (%(tenant_id)s, %(ontology_ver)s, %(term_id)s, %(business_domain)s, %(name)s,"
                            " %(aliases)s, %(entity_kind)s, %(description)s, %(track)s, %(governance_tier)s,"
                            " %(owner_role)s, %(acl_tags)s, %(embedding)s::vector, %(properties)s::jsonb,"
                            " %(valid_period)s::tstzrange, %(created_at)s, %(expired_at)s)",
                            [
                                {
                                    **row,
                                    "embedding": row["embedding"] if isinstance(row["embedding"], str) else embedding_literal(row["embedding"]),
                                    "aliases": list(row.get("aliases") or []),
                                    "acl_tags": list(row.get("acl_tags") or []),
                                    "properties": json.dumps(row.get("properties") or {}, default=_json_default),
                                    "valid_period": period(row),
                                }
                                for row in rows
                            ],
                        )
                    elif table == "relation":
                        cursor.executemany(
                            "INSERT INTO ontology.relation (tenant_id, ontology_ver, relation_id, source_id,"
                            " target_id, relation_type, label, track, business_domain, properties, evidence_ids,"
                            " acl_tags, valid_period, created_at, expired_at) VALUES (%(tenant_id)s,"
                            " %(ontology_ver)s, %(relation_id)s, %(source_id)s, %(target_id)s, %(relation_type)s,"
                            " %(label)s, %(track)s, %(business_domain)s, %(properties)s::jsonb, %(evidence_ids)s,"
                            " %(acl_tags)s, %(valid_period)s::tstzrange, %(created_at)s, %(expired_at)s)",
                            [
                                {
                                    **row,
                                    "properties": json.dumps(row.get("properties") or {}, default=_json_default),
                                    "evidence_ids": list(row.get("evidence_ids") or []),
                                    "acl_tags": list(row.get("acl_tags") or []),
                                    "valid_period": period(row),
                                }
                                for row in rows
                            ],
                        )
                    elif table == "mapping":
                        cursor.executemany(
                            "INSERT INTO ontology.mapping (tenant_id, ontology_ver, mapping_id, term_id,"
                            " business_domain, source_type, physical_ref, aggregation_expr, join_paths, grain,"
                            " priority, title, description, track, evidence_ids, acl_tags, schema_profile,"
                            " valid_period, created_at, expired_at) VALUES (%(tenant_id)s, %(ontology_ver)s,"
                            " %(mapping_id)s, %(term_id)s, %(business_domain)s, %(source_type)s, %(physical_ref)s,"
                            " %(aggregation_expr)s, %(join_paths)s::jsonb, %(grain)s, %(priority)s, %(title)s,"
                            " %(description)s, %(track)s, %(evidence_ids)s, %(acl_tags)s, %(schema_profile)s::jsonb,"
                            " %(valid_period)s::tstzrange, %(created_at)s, %(expired_at)s)",
                            [
                                {
                                    **row,
                                    "join_paths": json.dumps(row.get("join_paths") or [], default=_json_default),
                                    "evidence_ids": list(row.get("evidence_ids") or []),
                                    "acl_tags": list(row.get("acl_tags") or []),
                                    "schema_profile": json.dumps(row.get("schema_profile") or {}, default=_json_default),
                                    "valid_period": period(row),
                                }
                                for row in rows
                            ],
                        )
                    elif table == "constraint_rule":
                        cursor.executemany(
                            "INSERT INTO ontology.constraint_rule (tenant_id, ontology_ver, constraint_id,"
                            " business_domain, target_ids, constraint_type, natural_language_rule,"
                            " executable_predicate, severity, priority, title, description, track, evidence_ids,"
                            " acl_tags, valid_period, created_at, expired_at) VALUES (%(tenant_id)s,"
                            " %(ontology_ver)s, %(constraint_id)s, %(business_domain)s, %(target_ids)s,"
                            " %(constraint_type)s, %(natural_language_rule)s, %(executable_predicate)s,"
                            " %(severity)s, %(priority)s, %(title)s, %(description)s, %(track)s, %(evidence_ids)s,"
                            " %(acl_tags)s, %(valid_period)s::tstzrange, %(created_at)s, %(expired_at)s)",
                            [
                                {
                                    **row,
                                    "target_ids": list(row.get("target_ids") or []),
                                    "evidence_ids": list(row.get("evidence_ids") or []),
                                    "acl_tags": list(row.get("acl_tags") or []),
                                    "valid_period": period(row),
                                }
                                for row in rows
                            ],
                        )
                    elif table == "evidence":
                        cursor.executemany(
                            "INSERT INTO ontology.evidence (tenant_id, ontology_ver, evidence_id,"
                            " business_domain, target_ids, evidence_type, title, description, source_uri,"
                            " probe_query, observed_sample, verified_at, ttl_days, verifier, acl_tags,"
                            " valid_period, created_at, expired_at) VALUES (%(tenant_id)s, %(ontology_ver)s,"
                            " %(evidence_id)s, %(business_domain)s, %(target_ids)s, %(evidence_type)s, %(title)s,"
                            " %(description)s, %(source_uri)s, %(probe_query)s, %(observed_sample)s::jsonb,"
                            " %(verified_at)s, %(ttl_days)s, %(verifier)s, %(acl_tags)s,"
                            " %(valid_period)s::tstzrange, %(created_at)s, %(expired_at)s)",
                            [
                                {
                                    **row,
                                    "target_ids": list(row.get("target_ids") or []),
                                    "acl_tags": list(row.get("acl_tags") or []),
                                    "observed_sample": json.dumps(row.get("observed_sample") or {}, default=_json_default),
                                    "valid_period": period(row),
                                }
                                for row in rows
                            ],
                        )
                # COMMIT 时 DEFERRED 触发器（环、指标绑定）最后把关；违例抛错即回滚。
        except psycopg.Error as error:
            raise GuardViolation(
                f"PostgreSQL 候选事务被约束拒绝（SQLSTATE {getattr(error, 'sqlstate', '?')}）：{str(error).strip()[:200]}",
                code="PG_GUARD",
            ) from error

    def _live_domains(self, rows_by_table: list[tuple[str, list[dict[str, Any]]]]) -> tuple[str, ...]:
        return tuple(sorted({row["business_domain"] for table, rows in rows_by_table if table == "term" for row in rows}))

    # ------------------------------------------------------------------ #
    # 阶段推进
    # ------------------------------------------------------------------ #
    def collect_evidence(self, issue: IssueRecord) -> str:
        """EVIDENCE_COLLECTED：对事件点名的映射做只读探针（时效核验，不写任何数据）。"""
        registry = self.ledger.fixtures("probe_sources")
        checked: list[str] = []
        stale: list[str] = []
        for mapping_id in self._event_mappings(issue):
            try:
                source = probe_mod.registration_for(registry, mapping_id)
                result = probe_mod.verify_semantic_probe(
                    self.settings.probe_database_url, source, tenant_id=issue.tenant_id
                )
            except Exception as error:  # 探测失败必须留痕而非吞掉（未登记/超时/连接均在此现形）
                checked.append(f"{mapping_id}(探测失败:{type(error).__name__})")
                continue
            checked.append(f"{mapping_id}({result['row_count']}行)")
            for evidence in self._parent_evidence_for(issue, mapping_id):
                verdict = probe_mod.revalidate_evidence(evidence, result)
                if verdict["stale"]:
                    stale.append(f"{evidence['evidence_id']}:{'；'.join(verdict['reasons'])[:60]}")
        return f"证据收集：探针 {checked}；过期证据 {stale or '无'}"

    def _event_mappings(self, issue: IssueRecord) -> list[str]:
        return sorted(
            {
                op.get("mapping_id", "")
                for op in self._proposals(issue)[0]
                if op.get("mapping_id")
            }
        ) if self._proposals(issue) else []

    def _proposals(self, issue: IssueRecord) -> list[list[dict[str, Any]]]:
        return list(self._issue_meta(issue).get("proposals", []))

    def _issue_meta(self, issue: IssueRecord) -> dict[str, Any]:
        return self._meta_cache.get(issue.id, {})

    def gap_summary(self, issue: IssueRecord) -> str:
        proposals = self._proposals(issue)
        if not proposals:
            return "差距分析：无可用提案"
        first = proposals[0]
        ops = "、".join(sorted({op["op"] for op in first}))
        return f"差距分析：现有本体相对证据缺少 [{ops}] 覆盖，进入 DSL 提案"

    # ------------------------------------------------------------------ #
    # 主循环
    # ------------------------------------------------------------------ #
    def drive(self, issue_id: str, *, meta: dict[str, Any] | None = None) -> IssueRecord:
        """把工单推到 PENDING_APPROVAL / 终态；每个阶段都是账本上的一次转换。"""
        self._meta_cache = {**(self._meta_cache if hasattr(self, "_meta_cache") else {}), issue_id: meta or {}}
        issue = self.ledger.fetch(issue_id)
        assert issue is not None
        while True:
            if issue.state in {"GATED", "PENDING_APPROVAL", "PUBLISHED", "REJECTED", "INCOMPLETE", "ROLLED_BACK"}:
                return issue
            if issue.state == "DETECTED":
                issue = self.ledger.transition(
                    issue_id, to_state="EVIDENCE_COLLECTED", actor="governance-engine",
                    reason=self.collect_evidence(issue),
                )
                continue
            if issue.state == "EVIDENCE_COLLECTED":
                issue = self.ledger.transition(
                    issue_id, to_state="GAP_ANALYZED", actor="governance-engine", reason=self.gap_summary(issue)
                )
                continue
            if issue.state == "GAP_ANALYZED":
                proposals = self._proposals(issue)
                index = min(issue.attempts, len(proposals) - 1)
                raw = proposals[index] if proposals else []
                feedback = self._peek(issue_id).get("retry_guard", "")
                if feedback:
                    self._stash(issue_id, {"retry_guard": ""})
                issue = self.ledger.transition(
                    issue_id, to_state="PATCH_PROPOSED", actor="evolution-service",
                    reason=(feedback or f"提交结构化 Patch DSL（第 {index + 1} 份提案，{len(raw)} 项操作）"),
                    patch=raw,
                )
                continue
            if issue.state == "PATCH_PROPOSED":
                issue = self._attempt_validate(issue)
                continue
            if issue.state == "VALIDATED":
                issue = self._impact_stage(issue)
                continue
            if issue.state == "IMPACT_ANALYZED":
                issue = self._gate_stage(issue)
                continue
            raise InvalidPatch(f"引擎无法从状态 {issue.state} 推进")

    # -- PATCH_PROPOSED → VALIDATED：应用 + 双重确定性校验 ---------------- #
    def _attempt_validate(self, issue: IssueRecord) -> IssueRecord:
        proposals = self._proposals(issue)
        raw = issue.patch or (proposals[-1] if proposals else [])
        attempts = issue.attempts + 1
        candidate_ver = patch_mod.candidate_version(issue.base_version, issue.id, attempts)
        guard: str = ""
        try:
            operations = parse_patch(raw)
            rows = self.load_base_rows(issue.tenant_id, issue.base_version)
            parent_graph = patch_mod.clone_candidate(rows, tenant_id=issue.tenant_id, base_version=issue.base_version, candidate_ver=issue.base_version)
            graph = patch_mod.clone_candidate(rows, tenant_id=issue.tenant_id, base_version=issue.base_version, candidate_ver=candidate_ver)
            applied = patch_mod.apply_patch(graph, operations, source_tier=issue.tier, now=self.now())
            findings = validate_mod.run_deterministic_checks(graph, now=self.now())
            if findings:
                first = findings[0]
                raise GuardViolation(first["detail"], code=first["code"])
            # 第二道闸：真库事务 + PG 约束/触发器；失败即回滚，一行不剩。
            self.materialize(graph, source_track=self._source_track(issue))
            self._stash(issue.id, {"graph": graph, "parent_graph": parent_graph, "applied": applied, "candidate_ver": candidate_ver})
            return self.ledger.transition(
                issue.id, to_state="VALIDATED", actor="governance-engine",
                reason=f"确定性校验通过（{len(applied)} 项 DSL 原子应用，候选版本 {candidate_ver}）",
                patch=applied, candidate_ver=candidate_ver, attempts=attempts,
            )
        except (InvalidPatch, GuardViolation) as error:
            label = f"[{error.code}] " if isinstance(error, GuardViolation) and error.code != "GUARD" else ""
            self.discard_candidate(candidate_ver)
            if attempts >= issue.budget:
                return self.ledger.transition(
                    issue.id, to_state="INCOMPLETE", actor="governance-engine",
                    reason=f"预算耗尽（{issue.attempts + 1}/{issue.budget}）：{label}{error.detail}；候选事务已整体回滚",
                    attempts=attempts,
                )
            self._stash(issue.id, {"retry_guard": f"{label}{error.detail}"})
            return self.ledger.transition(
                issue.id, to_state="GAP_ANALYZED", actor="governance-engine",
                reason=f"校验失败（预算内重试）：{label}{error.detail}",
                attempts=attempts,
            )

    def _source_track(self, issue: IssueRecord) -> str:
        from .contracts import TIER_TO_SOURCE_TRACK

        return TIER_TO_SOURCE_TRACK[issue.tier]

    def _stash(self, issue_id: str, values: dict[str, Any]) -> None:
        if not hasattr(self, "_runtime"):
            self._runtime: dict[str, dict[str, Any]] = {}
        self._runtime.setdefault(issue_id, {}).update(values)

    def _peek(self, issue_id: str) -> dict[str, Any]:
        return getattr(self, "_runtime", {}).get(issue_id, {})

    # -- VALIDATED → IMPACT_ANALYZED ------------------------------------- #
    def _impact_stage(self, issue: IssueRecord) -> IssueRecord:
        runtime = self._peek(issue.id)
        graph: patch_mod.CandidateGraph = runtime["graph"]
        seed_ids: set[str] = set()
        for op in issue.patch:
            for key in ("concept_id", "mapping_id", "constraint_id", "relation_id", "from_id", "into_id", "source_id", "target_id"):
                value = op.get(key)
                if isinstance(value, str) and value:
                    seed_ids.add(value)
            new = op.get("new") or {}
            seed_ids.update(new.get("into", []) if isinstance(new.get("into"), list) else [])
        agents = self.ledger.fixtures("agents")
        items = impact_mod.analyze_impact(graph, sorted(seed_ids), agents=agents, now=self.now())
        return self.ledger.transition(
            issue.id,
            to_state="IMPACT_ANALYZED",
            actor="governance-engine",
            reason=f"影响面：{len(items)} 项下游资产（指标/规则/Agent，1–3 跳防环）",
            impact=items,
        )

    # -- IMPACT_ANALYZED → GATED：四层评估 + 预测核对 --------------------- #
    def _gate_stage(self, issue: IssueRecord) -> IssueRecord:
        runtime = self._peek(issue.id)
        graph: patch_mod.CandidateGraph = runtime["graph"]
        parent_graph: patch_mod.CandidateGraph = runtime["parent_graph"]
        now = self.now()
        findings = validate_mod.run_deterministic_checks(graph, now=now)
        shacl = validate_mod.shacl_report(graph, now=now)
        counts = {
            "terms": len(graph.terms),
            "relations": len(graph.relations),
            "mappings": len(graph.mappings),
            "constraints": len(graph.constraints),
            "evidences": len(graph.evidences),
        }
        l1 = eval_mod.l1_structure_report(findings, shacl, counts)
        probe_rows = self._probe_rows(issue, graph, parent_graph)
        l2 = eval_mod.l2_facts_report(probe_rows)
        domains = self._live_domains(self.load_base_rows(issue.tenant_id, issue.base_version))
        tasks = [t for t in self.ledger.fixtures("tasks") if t["tenant_id"] == issue.tenant_id]
        from .agent_task import business_request
        data = None
        if any(business_request(task) is not None for task in tasks):
            # L4 业务读数绑定声明的只读快照版本（governance-bootstrap 物化的投影），
            # 在线 app.* 表的普通订单写入不得进入门控判定。
            from .snapshot import GovernanceSnapshotData
            data = GovernanceSnapshotData(
                self.settings.governance_database_url, eval_mod.SNAPSHOT_ID
            )
        harness = eval_mod.EvaluationHarness(
            reader=self.reader,
            parent_scope=self.harness_scope(issue, issue.base_version, domains),
            candidate_scope=self.harness_scope(issue, graph.candidate_ver, domains),
            competency_questions=[q for q in self.ledger.fixtures("competency_questions") if q["tenant_id"] == issue.tenant_id],
            tasks=tasks,
            data=data,
        )
        paired = eval_mod.paired_evaluation(harness)
        predictions = eval_mod.verify_predictions(issue.expected_improvements, paired, l2["metrics"])
        parent_l3 = paired["parent"]["l3"]
        candidate_l3 = paired["candidate"]["l3"]
        l3 = eval_mod.l3_recall_report(parent_l3, candidate_l3)
        l4 = eval_mod.l4_e2e_report(paired, predictions)
        reports = [l1, l2, l3, l4]
        self.ledger.record_reports(issue.id, graph.candidate_ver, reports)
        accepted = l1["passed"] and l2["passed"] and l3["passed"] and l4["passed"] \
            and all(row["met"] for row in predictions)
        summary = (
            f"四层评估：L1 {'过' if l1['passed'] else '否'}/L2 {'过' if l2['passed'] else '否'}"
            f"/L3 {'过' if l3['passed'] else '否'}/L4 {'过' if l4['passed'] else '否'}"
            f"；预测成立 {sum(1 for r in predictions if r['met'])}/{len(predictions)}"
        )
        if not accepted:
            attempts = issue.attempts
            if attempts >= issue.budget:
                self.discard_candidate(graph.candidate_ver)
                return self.ledger.transition(
                    issue.id, to_state="INCOMPLETE", actor="governance-engine",
                    reason=f"门控未达标且预算耗尽：{summary}；候选已回滚",
                )
            return self.ledger.transition(
                issue.id, to_state="GAP_ANALYZED", actor="governance-engine",
                reason=f"门控未达标（预算内重试）：{summary}",
            )
        if issue.tier == "L1":
            return self.ledger.transition(
                issue.id, to_state="GATED", actor="governance-engine", reason=summary + "；仅 L1 变更：自动放行",
            )
        return self.ledger.transition(
            issue.id, to_state="GATED", actor="governance-engine", reason=summary + f"；含 {issue.tier} 变更：待签批",
        )

    def _probe_rows(
        self,
        issue: IssueRecord,
        graph: patch_mod.CandidateGraph,
        parent_graph: patch_mod.CandidateGraph,
    ) -> list[dict[str, Any]]:
        registry = self.ledger.fixtures("probe_sources")
        touched = sorted({op.get("mapping_id", "") for op in issue.patch if op.get("mapping_id")} | set(self._event_mappings(issue)))
        rows: list[dict[str, Any]] = []
        now = self.now()
        for mapping_id in touched:
            if not mapping_id:
                continue
            try:
                source = probe_mod.registration_for(registry, mapping_id)
                result = probe_mod.verify_semantic_probe(self.settings.probe_database_url, source, tenant_id=issue.tenant_id)
            except InvalidPatch as error:
                rows.append({"mapping_id": mapping_id, "probe_failed": True, "reason": error.detail})
                continue
            parents = [
                ev for ev in parent_graph.evidences
                if mapping_id in ev["target_ids"] and validate_mod._live(ev, now)
            ]
            candidates = [ev for ev in graph.evidences if mapping_id in ev["target_ids"] and validate_mod._live(ev, now)]
            stale_parent = any(
                probe_mod.revalidate_evidence(ev, result, ttl_days=ev.get("ttl_days"), now=now)["stale"] for ev in parents
            ) if parents else False
            # "候选修复了证据链"＝候选里指向该映射的证据并非全部过期（新增的复核证据
            # 让链条重新可核），而不是旧证据本身消失——DSL 没有删证据的操作，all() 是唯一自洽口径。
            stale_candidate = all(
                probe_mod.revalidate_evidence(ev, result, ttl_days=ev.get("ttl_days"), now=now)["stale"] for ev in candidates
            ) if candidates else stale_parent
            rows.append({
                "mapping_id": mapping_id,
                "probe": result,
                "probe_failed": False,
                "stale_parent": stale_parent,
                "stale_candidate": stale_candidate,
            })
        return rows

    def _parent_evidence_for(self, issue: IssueRecord, mapping_id: str) -> list[dict[str, Any]]:
        cache = self._peek(issue.id).get("parent_evidences")
        if cache is None:
            rows = self.load_base_rows(issue.tenant_id, issue.base_version)
            cache = dict(rows).get("evidence", [])
            self._stash(issue.id, {"parent_evidences": cache})
        return [row for row in cache if mapping_id in row["target_ids"]]

    # -- GATED 分叉 + 人工决策后的收尾 ------------------------------------ #
    def publish_or_hold(self, issue_id: str) -> IssueRecord:
        """GATED 之后的第八阶段：L1 自动发布，L2/L3 进入待审批。"""
        issue = self.ledger.fetch(issue_id)
        assert issue is not None
        if issue.state != "GATED":
            return issue
        if issue.tier == "L1":
            return self.ledger.transition(
                issue_id, to_state="PUBLISHED", actor="governance-engine",
                reason="Accept 且仅 L1 变更：候选进入发布就绪态（运行时切换归 D06）",
            )
        return self.ledger.transition(
            issue_id, to_state="PENDING_APPROVAL", actor="governance-engine",
            reason=f"Accept 且含 {issue.tier} 变更：等待 {'权威 Owner' if issue.tier == 'L3' else '业务/数据负责人'} 签批",
        )

    def drive_to_decision(self, issue_id: str, *, meta: dict[str, Any] | None = None) -> IssueRecord:
        issue = self.drive(issue_id, meta=meta)
        issue = self.publish_or_hold(issue.id)
        retry_guard = self._peek(issue.id).get("retry_guard")
        if retry_guard:
            self._stash(issue.id, {"retry_guard": ""})
        return issue

    # -- 人工回滚 ---------------------------------------------------------- #
    def rollback(self, issue_id: str, *, actor: str, reason: str = "线上灰度异常触发回滚") -> IssueRecord:
        issue = self.ledger.fetch(issue_id)
        assert issue is not None
        self.discard_candidate(issue.candidate_ver or "")
        return self.ledger.transition(
            issue_id, to_state="ROLLED_BACK", actor=actor, reason=reason + "（候选资产整版退役，在线读路径不变）"
        )


def _term_row(row: dict[str, Any]) -> dict[str, Any]:
    import ast

    embedding = row["embedding"]
    if isinstance(embedding, str):
        embedding = ast.literal_eval(embedding)
    properties = row.get("properties")
    if isinstance(properties, str):
        properties = json.loads(properties)
    return {
        **row,
        "embedding": embedding,
        "properties": properties or {},
        "valid_to": _open_upper(row.get("valid_to")),
        "valid_from": _moment(row["valid_from"]),
        "created_at": _moment(row["created_at"]),
        "expired_at": _open_upper(row.get("expired_at")),
    }


def _edge_row(row: dict[str, Any]) -> dict[str, Any]:
    for key in ("properties", "join_paths", "observed_sample", "schema_profile"):
        if isinstance(row.get(key), str):
            row[key] = json.loads(row[key])
    return {
        **row,
        "valid_from": _moment(row["valid_from"]),
        "valid_to": _open_upper(row.get("valid_to")),
        "created_at": _moment(row["created_at"]),
        "expired_at": _open_upper(row.get("expired_at")),
        "verified_at": _moment(row.get("verified_at")) if row.get("verified_at") else None,
    }


_FAR_FUTURE = datetime(9000, 1, 1, tzinfo=timezone.utc)


def _moment(value: Any) -> datetime:
    if isinstance(value, datetime):
        moment = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    elif value is None:
        return datetime.max.replace(tzinfo=timezone.utc)
    else:
        moment = datetime.fromisoformat(str(value))
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=timezone.utc)
    return moment


def _open_upper(value: Any) -> datetime | None:
    """PG upper(inf) 归一回 None：''valid_to is None'' 是全链路唯一的开区间表示。"""
    if value is None:
        return None
    moment = _moment(value)
    return None if moment >= _FAR_FUTURE else moment
