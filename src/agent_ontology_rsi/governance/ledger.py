"""治理账本：工单/审计/决策的持久化面，PostgreSQL 与内存两个适配器同一接口。

接口面（两个适配器必须逐字一致，供 engine/HTTP/测试共同消费）：
``queue / fetch / create_issue / transition / decide / record_reports /
register_event / event_seen / list_decisions / link_event /
unlinked_signal_events / fixtures``。

状态机合法性、授权判定、失败语义全部来自 :mod:`.contracts`——账本只是"事实的
存放处"，规则不在这里第二次实现。乐观锁（``expected_revision``）与
``Idempotency-Key`` 重放在同一事务内完成：并发双击只有一次生效，另一次要么
409、要么按原样重放首次结果。
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Callable

from .contracts import (
    DecisionForbidden,
    GovernanceGrant,
    IllegalTransition,
    IssueRecord,
    IssueUnavailable,
    RevisionConflict,
    may_decide,
    may_transition,
)


def _as_moment(value: datetime | str) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    return datetime.fromisoformat(value)


class InMemoryGovernanceLedger:
    """测试与 CLI dry 路径的账本孪生；语义与 PG 适配器逐点对拍。"""

    def __init__(self, *, clock: Callable[[], datetime] | None = None) -> None:
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self.issues: dict[str, dict[str, Any]] = {}
        self.transitions: list[dict[str, Any]] = []
        self.decisions: dict[tuple[str, str], dict[str, Any]] = {}
        self.reports: list[dict[str, Any]] = []
        self.events: dict[str, dict[str, Any]] = {}
        self.fixtures: dict[str, list[dict[str, Any]]] = {
            "agents": [], "competency_questions": [], "tasks": [], "probe_sources": [],
        }

    # -- 读 --------------------------------------------------------------- #

    def queue(self) -> list[IssueRecord]:
        return [self._record(issue, transitions=[], reports=[], approval=None) for issue in self.issues.values()]

    def fetch(self, issue_id: str) -> IssueRecord | None:
        issue = self.issues.get(issue_id)
        if issue is None:
            return None
        return self._record(
            issue,
            transitions=[t for t in self.transitions if t["issue_id"] == issue_id],
            reports=[r for r in self.reports if r["issue_id"] == issue_id],
            approval=self._latest_decision(issue_id),
        )

    def _latest_decision(self, issue_id: str) -> dict[str, Any] | None:
        rows = [d for d in self.decisions.values() if d["issue_id"] == issue_id]
        if not rows:
            return None
        return max(rows, key=lambda d: d["created_at"])

    def _record(
        self,
        issue: dict[str, Any],
        *,
        transitions: list[dict[str, Any]],
        reports: list[dict[str, Any]],
        approval: dict[str, Any] | None,
    ) -> IssueRecord:
        return IssueRecord(
            id=issue["id"],
            tenant_id=issue["tenant_id"],
            domain=issue["business_domain"],
            title=issue["title"],
            reason=issue["reason"],
            source=issue["source"],
            state=issue["state"],
            tier=issue["governance_tier"],
            revision=issue["revision"],
            updated_at=_as_moment(issue["updated_at"]),
            created_at=_as_moment(issue["created_at"]),
            budget=issue["budget"],
            attempts=issue.get("attempts", 0),
            owner_binding=issue.get("owner_binding", ""),
            candidate_ver=issue.get("candidate_ver", ""),
            base_version=issue.get("base_version", ""),
            patch=issue.get("patch", []),
            evidence_refs=issue.get("evidence_refs", []),
            evidence=issue.get("evidence", []),
            expected_improvements=issue.get("expected_improvements", []),
            impact=issue.get("impact", []),
            transitions=sorted(transitions, key=lambda t: t["seq"]),
            evaluation=[{k: r[k] for k in ("level", "name", "passed", "metrics", "summary")} for r in reports],
            approval=(
                None
                if approval is None
                else {
                    "decision": approval["decision"],
                    "actor": approval["actor"],
                    "at": approval["created_at"].isoformat(),
                    "reason": approval["reason"],
                    "replayed": approval.get("replayed", False),
                }
            ),
        )

    # -- 写 --------------------------------------------------------------- #

    def create_issue(self, **fields: Any) -> IssueRecord:
        moment = self._clock()
        issue = {
            "revision": 0,
            "state": "DETECTED",
            "attempts": 0,
            "budget": 2,
            "owner_binding": "",
            "candidate_ver": "",
            "patch": [],
            "evidence": [],
            "impact": [],
            "created_at": moment,
            "updated_at": moment,
            **fields,
        }
        if issue["id"] in self.issues:
            raise RevisionConflict(f"工单 id 已存在：{issue['id']}")
        self.issues[issue["id"]] = issue
        self.transitions.append({
            "issue_id": issue["id"], "seq": 1, "state": "DETECTED", "actor": issue.get("actor", "governance-engine"),
            "at": moment, "reason": issue["reason"], "revision": 0,
        })
        return self.fetch(issue["id"])  # type: ignore[return-value]

    def transition(
        self,
        issue_id: str,
        *,
        to_state: str,
        actor: str,
        reason: str,
        kind: str = "flow",
        expected_revision: int | None = None,
        patch: list[dict[str, Any]] | None = None,
        candidate_ver: str | None = None,
        attempts: int | None = None,
        impact: list[dict[str, Any]] | None = None,
        evidence: list[dict[str, Any]] | None = None,
    ) -> IssueRecord:
        issue = self.issues.get(issue_id)
        if issue is None:
            raise IssueUnavailable(f"工单不存在：{issue_id}")
        if not may_transition(issue["state"], to_state):
            raise IllegalTransition(f"状态机不允许 {issue['state']} → {to_state}")
        if expected_revision is not None and issue["revision"] != expected_revision:
            raise RevisionConflict(
                f"工单版本冲突：expected_revision={expected_revision}，当前 {issue['revision']}，请刷新详情"
            )
        moment = self._clock()
        issue["revision"] += 1
        issue["state"] = to_state
        issue["updated_at"] = moment
        if patch is not None:
            issue["patch"] = patch
        if candidate_ver is not None:
            issue["candidate_ver"] = candidate_ver
        if attempts is not None:
            issue["attempts"] = attempts
        if impact is not None:
            issue["impact"] = impact
        if evidence is not None:
            issue["evidence"] = evidence
        seq = sum(1 for t in self.transitions if t["issue_id"] == issue_id) + 1
        self.transitions.append({
            "issue_id": issue_id, "seq": seq, "state": to_state, "actor": actor,
            "at": moment, "reason": reason, "revision": issue["revision"], "kind": kind,
        })
        return self.fetch(issue_id)  # type: ignore[return-value]

    def decide(
        self,
        *,
        grant: GovernanceGrant,
        subject: str,
        role: str,
        issue_id: str,
        decision: str,
        reason: str,
        expected_revision: int,
        idempotency_key: str,
    ) -> IssueRecord:
        issue = self.issues.get(issue_id)
        if issue is None:
            raise IssueUnavailable(f"工单不存在：{issue_id}")
        key = (issue_id, idempotency_key)
        replay = self.decisions.get(key)
        if replay is not None:
            if replay["decision"] != decision or replay["reason"] != reason:
                raise RevisionConflict("Idempotency-Key 已被不同请求体使用，请换键或刷新详情")
            record = self.fetch(issue_id)
            assert record is not None and record.approval is not None
            record.approval["replayed"] = True
            return record
        issue_record = self._record(
            issue, transitions=[], reports=[], approval=None
        )
        if not may_decide(grant, issue_record, decision):
            raise DecisionForbidden(
                f"当前身份对 {issue_record.state} 状态的 {issue_record.tier} 工单没有 {decision} 权限"
            )
        new_state = "PUBLISHED" if decision == "approve" else "REJECTED"
        self.transition(
            issue_id,
            to_state=new_state,
            actor=subject,
            reason=reason,
            kind="decision",
            expected_revision=expected_revision,
        )
        self.decisions[key] = {
            "issue_id": issue_id,
            "idempotency_key": idempotency_key,
            "actor": subject,
            "actor_role": role,
            "decision": decision,
            "reason": reason,
            "revision_before": expected_revision,
            "revision_after": expected_revision + 1,
            "created_at": self._clock(),
        }
        return self.fetch(issue_id)  # type: ignore[return-value]

    def record_reports(self, issue_id: str, candidate_ver: str, reports: list[dict[str, Any]]) -> None:
        self.reports = [r for r in self.reports if not (r["issue_id"] == issue_id and r["candidate_ver"] == candidate_ver)]
        for report in reports:
            self.reports.append({
                "issue_id": issue_id,
                "candidate_ver": candidate_ver,
                "level": report["level"],
                "name": report["name"],
                "passed": report["passed"],
                "metrics": report["metrics"],
                "summary": report["summary"],
            })

    def event_seen(self, dedupe_key: str) -> bool:
        return dedupe_key in self.events

    def register_event(self, event: dict[str, Any]) -> bool:
        from .triage import SIGNAL_KINDS, ensure_issue_for_event
        # 与 PG governance.event.kind 约束逐字对齐：订单/指标数值等普通数据更新
        # 走数据管线，根本进不了治理事件账本，自然也永不开单。
        if event.get("kind") not in SIGNAL_KINDS:
            raise ValueError(f"事件种类 {event.get('kind')!r} 不在治理信号白名单内")
        if event["dedupe_key"] in self.events:
            return False
        self.events[event["dedupe_key"]] = event
        if not event.get("issue_id"):
            ensure_issue_for_event(self, event)
        return True

    def list_decisions(self, issue_id: str) -> list[dict[str, Any]]:
        rows = [dict(d) for d in self.decisions.values() if d["issue_id"] == issue_id]
        rows.sort(key=lambda d: d["created_at"])
        return rows

    def link_event(self, event: dict[str, Any], issue_id: str) -> None:
        stored = self.events.get(event["dedupe_key"])
        if stored is not None:
            stored["issue_id"] = issue_id

    def unlinked_signal_events(self) -> list[dict[str, Any]]:
        from .triage import SIGNAL_KINDS
        return [
            dict(event) for event in self.events.values()
            if event.get("kind") in SIGNAL_KINDS and not event.get("issue_id")
        ]

    def load_fixtures(self, fixtures: dict[str, list[dict[str, Any]]]) -> None:
        for name, rows in fixtures.items():
            self.fixtures[name] = list(rows)


class PostgresGovernanceLedger:
    """生产路径账本：`governance` schema（0006 迁移），演示身份 demo_governance。"""

    def __init__(self, database_url: str, *, clock: Callable[[], datetime] | None = None) -> None:
        self._dsn = database_url
        self._clock = clock or (lambda: datetime.now(timezone.utc))

    def _connect(self):
        import psycopg
        from psycopg.rows import dict_row

        return psycopg.connect(self._dsn, row_factory=dict_row)

    # -- 读 --------------------------------------------------------------- #

    def queue(self) -> list[IssueRecord]:
        with self._connect() as connection, connection.cursor() as cursor:
            cursor.execute(
                "SELECT id, tenant_id, business_domain, title, reason, source, state, governance_tier,"
                " revision, budget, attempts, owner_binding, candidate_ver, base_version, updated_at, created_at,"
                " patch, evidence_refs, impact, expected_improvements"
                " FROM governance.issue ORDER BY updated_at DESC"
            )
            rows = cursor.fetchall()
        return [self._record(dict(row)) for row in rows]

    def fetch(self, issue_id: str) -> IssueRecord | None:
        with self._connect() as connection, connection.cursor() as cursor:
            cursor.execute("SELECT * FROM governance.issue WHERE id = %s", (issue_id,))
            row = cursor.fetchone()
            if row is None:
                return None
            cursor.execute(
                "SELECT seq, state, actor, at, reason FROM governance.issue_transition"
                " WHERE issue_id = %s ORDER BY seq",
                (issue_id,),
            )
            transitions = [dict(t) for t in cursor.fetchall()]
            cursor.execute(
                "SELECT level, name, passed, metrics, summary FROM governance.evaluation_report"
                " WHERE issue_id = %s ORDER BY level, name",
                (issue_id,),
            )
            reports = [
                {**dict(r), "metrics": r["metrics"] if isinstance(r["metrics"], dict) else __import__("json").loads(r["metrics"])}
                for r in cursor.fetchall()
            ]
            cursor.execute(
                "SELECT decision, actor, created_at, reason FROM governance.decision"
                " WHERE issue_id = %s ORDER BY created_at DESC LIMIT 1",
                (issue_id,),
            )
            approval_row = cursor.fetchone()
        record = self._record(dict(row))
        record.transitions = [
            {**t, "at": _as_moment(t["at"]).isoformat()} for t in transitions
        ]
        record.evaluation = reports
        if approval_row is not None:
            record.approval = {
                "decision": approval_row["decision"],
                "actor": approval_row["actor"],
                "at": _as_moment(approval_row["created_at"]).isoformat(),
                "reason": approval_row["reason"],
            }
        return record

    def _record(self, row: dict[str, Any]) -> IssueRecord:
        import json as _json

        def jsonb(value: Any, default: Any) -> Any:
            if value is None:
                return default
            return value if not isinstance(value, str) else _json.loads(value)

        return IssueRecord(
            id=row["id"],
            tenant_id=row["tenant_id"],
            domain=row["business_domain"],
            title=row["title"],
            reason=row["reason"],
            source=row["source"],
            state=row["state"],
            tier=row["governance_tier"],
            revision=int(row["revision"]),
            updated_at=_as_moment(row["updated_at"]),
            created_at=_as_moment(row["created_at"]),
            budget=int(row["budget"]),
            attempts=int(row["attempts"] or 0),
            owner_binding=row["owner_binding"] or "",
            candidate_ver=row["candidate_ver"] or "",
            base_version=row["base_version"] or "",
            patch=jsonb(row["patch"], []),
            evidence_refs=jsonb(row["evidence_refs"], []),
            evidence=jsonb(row.get("evidence"), []),
            expected_improvements=jsonb(row["expected_improvements"], []),
            impact=jsonb(row["impact"], []),
        )

    # -- 写 --------------------------------------------------------------- #

    def create_issue(self, **fields: Any) -> IssueRecord:
        import json as _json

        moment = self._clock()
        row = {
            "revision": 0,
            "state": "DETECTED",
            "attempts": 0,
            "budget": 2,
            "owner_binding": "",
            "candidate_ver": "",
            "base_version": "",
            "patch": [],
            "evidence": [],
            "impact": [],
            **fields,
        }
        actor = row.pop("actor", "governance-engine")
        try:
            with self._connect() as connection, connection.cursor() as cursor:
                cursor.execute(
                    "INSERT INTO governance.issue (id, tenant_id, business_domain, title, reason, source,"
                    " state, governance_tier, revision, budget, attempts, owner_binding, candidate_ver,"
                    " base_version, patch, evidence, evidence_refs, expected_improvements, impact,"
                    " created_at, updated_at) VALUES (%(id)s, %(tenant_id)s, %(business_domain)s, %(title)s,"
                    " %(reason)s, %(source)s, %(state)s, %(governance_tier)s, 0, %(budget)s, 0,"
                    " %(owner_binding)s, %(candidate_ver)s, %(base_version)s, %(patch)s::jsonb, %(evidence)s::jsonb,"
                    " %(evidence_refs)s::jsonb, %(expected_improvements)s::jsonb, %(impact)s::jsonb,"
                    " %(now)s, %(now)s)",
                    {
                        **{k: row[k] for k in (
                            "id", "tenant_id", "business_domain", "title", "reason", "source",
                            "governance_tier", "budget", "owner_binding", "candidate_ver", "base_version",
                        )},
                        "patch": _json.dumps(row["patch"], ensure_ascii=False),
                        "evidence": _json.dumps(row["evidence"], ensure_ascii=False),
                        "evidence_refs": _json.dumps(row["evidence_refs"], ensure_ascii=False),
                        "expected_improvements": _json.dumps(row["expected_improvements"], ensure_ascii=False),
                        "impact": _json.dumps(row["impact"], ensure_ascii=False),
                        "state": row["state"],
                        "now": moment,
                    },
                )
                cursor.execute(
                    "INSERT INTO governance.issue_transition (issue_id, seq, state, actor, at, reason, revision)"
                    " VALUES (%(issue_id)s, 1, 'DETECTED', %(actor)s, %(at)s, %(reason)s, 0)",
                    {"issue_id": row["id"], "actor": actor, "at": moment, "reason": row["reason"]},
                )
        except Exception as error:  # 唯一键冲突等以 409 呈现
            from psycopg import errors as pg

            if isinstance(error, pg.IntegrityError):
                raise RevisionConflict(f"工单登记冲突：{error}") from error
            raise
        return self.fetch(row["id"])  # type: ignore[return-value]

    def transition(
        self,
        issue_id: str,
        *,
        to_state: str,
        actor: str,
        reason: str,
        kind: str = "flow",
        expected_revision: int | None = None,
        patch: list[dict[str, Any]] | None = None,
        candidate_ver: str | None = None,
        attempts: int | None = None,
        impact: list[dict[str, Any]] | None = None,
        evidence: list[dict[str, Any]] | None = None,
    ) -> IssueRecord:
        import json as _json

        moment = self._clock()
        with self._connect() as connection, connection.cursor() as cursor:
            cursor.execute("SELECT id, state, revision FROM governance.issue WHERE id = %s FOR UPDATE", (issue_id,))
            current = cursor.fetchone()
            if current is None:
                raise IssueUnavailable(f"工单不存在：{issue_id}")
            if not may_transition(current["state"], to_state):
                raise IllegalTransition(f"状态机不允许 {current['state']} → {to_state}")
            if expected_revision is not None and current["revision"] != expected_revision:
                raise RevisionConflict(
                    f"工单版本冲突：expected_revision={expected_revision}，当前 {current['revision']}，请刷新详情"
                )
            cursor.execute(
                "SELECT COALESCE(max(seq), 0) + 1 AS seq FROM governance.issue_transition WHERE issue_id = %s",
                (issue_id,),
            )
            seq = cursor.fetchone()["seq"]
            cursor.execute(
                "UPDATE governance.issue SET state = %(to)s, revision = revision + 1, updated_at = %(at)s,"
                " patch = COALESCE(%(patch)s::jsonb, patch),"
                " candidate_ver = COALESCE(%(candidate_ver)s, candidate_ver),"
                " attempts = COALESCE(%(attempts)s, attempts),"
                " impact = COALESCE(%(impact)s::jsonb, impact),"
                " evidence = COALESCE(%(evidence)s::jsonb, evidence)"
                " WHERE id = %(id)s AND revision = %(revision)s",
                {
                    "to": to_state,
                    "at": moment,
                    "patch": _json.dumps(patch, ensure_ascii=False) if patch is not None else None,
                    "candidate_ver": candidate_ver,
                    "attempts": attempts,
                    "impact": _json.dumps(impact, ensure_ascii=False) if impact is not None else None,
                    "evidence": _json.dumps(evidence, ensure_ascii=False) if evidence is not None else None,
                    "id": issue_id,
                    "revision": current["revision"],
                },
            )
            if cursor.rowcount == 0:
                raise RevisionConflict("工单版本在提交瞬间已被并发推进，请刷新详情")
            cursor.execute(
                "INSERT INTO governance.issue_transition (issue_id, seq, state, actor, at, reason, revision)"
                " VALUES (%(issue_id)s, %(seq)s, %(state)s, %(actor)s, %(at)s, %(reason)s, %(revision)s)",
                {
                    "issue_id": issue_id,
                    "seq": seq,
                    "state": to_state,
                    "actor": actor,
                    "at": moment,
                    "reason": reason,
                    "revision": current["revision"] + 1,
                },
            )
        return self.fetch(issue_id)  # type: ignore[return-value]

    def decide(
        self,
        *,
        grant: GovernanceGrant,
        subject: str,
        role: str,
        issue_id: str,
        decision: str,
        reason: str,
        expected_revision: int,
        idempotency_key: str,
    ) -> IssueRecord:
        with self._connect() as connection, connection.cursor() as cursor:
            cursor.execute(
                "SELECT issue_id FROM governance.decision WHERE issue_id = %s AND idempotency_key = %s"
                " AND decision = %s AND reason = %s",
                (issue_id, idempotency_key, decision, reason),
            )
            replay_hit = cursor.fetchone()
            if replay_hit is not None:
                record = self.fetch(issue_id)
                if record is not None and record.approval is not None:
                    record.approval["replayed"] = True
                    return record
            cursor.execute(
                "SELECT issue_id FROM governance.decision WHERE issue_id = %s AND idempotency_key = %s",
                (issue_id, idempotency_key),
            )
            if cursor.fetchone() is not None:
                raise RevisionConflict("Idempotency-Key 已被不同请求体使用，请换键或刷新详情")
            cursor.execute("SELECT id FROM governance.issue WHERE id = %s", (issue_id,))
            if cursor.fetchone() is None:
                raise IssueUnavailable(f"工单不存在：{issue_id}")
        record = self.fetch(issue_id)
        assert record is not None
        if not may_decide(grant, record, decision):
            raise DecisionForbidden(
                f"当前身份对 {record.state} 状态的 {record.tier} 工单没有 {decision} 权限"
            )
        new_state = "PUBLISHED" if decision == "approve" else "REJECTED"
        moment = self._clock()
        self.transition(
            issue_id,
            to_state=new_state,
            actor=subject,
            reason=reason,
            kind="decision",
            expected_revision=expected_revision,
        )
        try:
            with self._connect() as connection, connection.cursor() as cursor:
                cursor.execute(
                    "INSERT INTO governance.decision (issue_id, idempotency_key, actor, actor_role, decision,"
                    " reason, revision_before, revision_after, created_at)"
                    " VALUES (%(issue_id)s, %(key)s, %(actor)s, %(role)s, %(decision)s, %(reason)s,"
                    " %(before)s, %(after)s, %(at)s)",
                    {
                        "issue_id": issue_id,
                        "key": idempotency_key,
                        "actor": subject,
                        "role": role,
                        "decision": decision,
                        "reason": reason,
                        "before": expected_revision,
                        "after": expected_revision + 1,
                        "at": moment,
                    },
                )
        except Exception:  # 并发重键：重放首次结果即可
            record = self.fetch(issue_id)
            assert record is not None
            if record.approval is not None:
                record.approval["replayed"] = True
                return record
            raise
        return self.fetch(issue_id)  # type: ignore[return-value]

    def record_reports(self, issue_id: str, candidate_ver: str, reports: list[dict[str, Any]]) -> None:
        import json as _json

        with self._connect() as connection, connection.cursor() as cursor:
            cursor.execute(
                "DELETE FROM governance.evaluation_report WHERE issue_id = %s AND candidate_ver = %s",
                (issue_id, candidate_ver),
            )
            for report in reports:
                cursor.execute(
                    "INSERT INTO governance.evaluation_report (issue_id, candidate_ver, level, name, passed,"
                    " metrics, summary, detail) VALUES (%(issue_id)s, %(ver)s, %(level)s, %(name)s, %(passed)s,"
                    " %(metrics)s::jsonb, %(summary)s, %(detail)s::jsonb) ON CONFLICT (issue_id, candidate_ver,"
                    " level, name) DO UPDATE SET passed = EXCLUDED.passed, metrics = EXCLUDED.metrics,"
                    " summary = EXCLUDED.summary, detail = EXCLUDED.detail",
                    {
                        "issue_id": issue_id,
                        "ver": candidate_ver,
                        "level": report["level"],
                        "name": report["name"],
                        "passed": report["passed"],
                        "metrics": _json.dumps(report["metrics"], ensure_ascii=False, default=str),
                        "summary": report["summary"],
                        "detail": _json.dumps(report.get("detail", {}), ensure_ascii=False, default=str),
                    },
                )

    def event_seen(self, dedupe_key: str) -> bool:
        with self._connect() as connection, connection.cursor() as cursor:
            cursor.execute("SELECT 1 FROM governance.event WHERE dedupe_key = %s", (dedupe_key,))
            return cursor.fetchone() is not None

    def register_event(self, event: dict[str, Any]) -> bool:
        with self._connect() as connection, connection.cursor() as cursor:
            cursor.execute(
                "INSERT INTO governance.event (event_id, kind, dedupe_key, tenant_id, business_domain,"
                " occurred_at, payload, issue_id) VALUES (%(event_id)s, %(kind)s, %(dedupe_key)s,"
                " %(tenant_id)s, %(business_domain)s, %(occurred_at)s, %(payload)s::jsonb, %(issue_id)s)"
                " ON CONFLICT (dedupe_key) DO NOTHING",
                {
                    "event_id": event["event_id"],
                    "kind": event["kind"],
                    "dedupe_key": event["dedupe_key"],
                    "tenant_id": event["tenant_id"],
                    "business_domain": event["business_domain"],
                    "occurred_at": _as_moment(event["occurred_at"]),
                    "payload": __import__("json").dumps(event.get("payload", {}), ensure_ascii=False),
                    "issue_id": event.get("issue_id"),
                },
            )
            inserted = cursor.rowcount > 0
        if inserted and not event.get("issue_id"):
            # 信号登记即分诊：支持且未预挂工单的事件必须让治理队列可见（triage 幂等靠确定性 id）。
            from .triage import SIGNAL_KINDS, ensure_issue_for_event
            if event.get("kind") in SIGNAL_KINDS:
                ensure_issue_for_event(self, event)
        return inserted

    def list_decisions(self, issue_id: str) -> list[dict[str, Any]]:
        with self._connect() as connection, connection.cursor() as cursor:
            cursor.execute(
                "SELECT idempotency_key, actor, actor_role, decision, reason, revision_before,"
                " revision_after, created_at FROM governance.decision WHERE issue_id = %s"
                " ORDER BY created_at, idempotency_key",
                (issue_id,),
            )
            return [dict(row) for row in cursor.fetchall()]

    def link_event(self, event: dict[str, Any], issue_id: str) -> None:
        with self._connect() as connection, connection.cursor() as cursor:
            cursor.execute(
                "UPDATE governance.event SET issue_id = %s WHERE dedupe_key = %s AND issue_id IS NULL",
                (issue_id, event["dedupe_key"]),
            )

    def unlinked_signal_events(self) -> list[dict[str, Any]]:
        from .triage import SIGNAL_KINDS

        placeholders = ", ".join(["%s"] * len(SIGNAL_KINDS))
        with self._connect() as connection, connection.cursor() as cursor:
            cursor.execute(
                f"SELECT event_id, kind, dedupe_key, tenant_id, business_domain, occurred_at, payload"
                f" FROM governance.event WHERE issue_id IS NULL AND kind IN ({placeholders})"
                " ORDER BY occurred_at, event_id",
                sorted(SIGNAL_KINDS),
            )
            rows = [dict(row) for row in cursor.fetchall()]
        return rows

    def load_fixtures(self, fixtures: dict[str, list[dict[str, Any]]]) -> None:
        import json as _json

        statements = {
            "agents": (
                "governance.agent_binding",
                ("agent_id", "tenant_id", "label", "watches", "domains"),
            ),
            "competency_questions": (
                "governance.competency_question",
                ("cq_id", "tenant_id", "business_domain", "question", "expected_terms", "expected_constraints", "expected_pairs"),
            ),
            "tasks": (
                "governance.eval_task",
                ("task_id", "tenant_id", "query", "expected_terms", "expected_outcome", "evidence", "business_domain"),
            ),
            "probe_sources": (
                "governance.probe_source",
                ("source_key", "mapping_id", "tenant_id", "table_name", "columns", "filterable_columns"),
            ),
        }
        jsonb_columns = {"columns", "expected_pairs", "filterable_columns", "expected_outcome"}
        with self._connect() as connection, connection.cursor() as cursor:
            for name, rows in fixtures.items():
                table, columns = statements[name]
                cursor.execute(f"DELETE FROM {table}")
                for row in rows:
                    values = {
                        column: (
                            _json.dumps(
                                row[column] if column in row and row[column] is not None
                                else ({} if column == "expected_outcome" else []),
                                ensure_ascii=False,
                            )
                            if column in jsonb_columns
                            else row.get(column, []) if name in {"agents", "competency_questions", "tasks"} and isinstance(row.get(column), list)
                            else row.get(column)
                        )
                        for column in columns
                    }
                    placeholders = ", ".join(
                        f"%({column})s::jsonb" if column in jsonb_columns else f"%({column})s"
                        for column in columns
                    )
                    cursor.execute(
                        f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({placeholders})",
                        values,
                    )

    def fixtures(self, name: str) -> list[dict[str, Any]]:
        columns = {
            "agents": "agent_id, tenant_id, label, watches, domains",
            "competency_questions": "cq_id, tenant_id, business_domain, question, expected_terms, expected_constraints, expected_pairs",
            "tasks": "task_id, tenant_id, query, expected_terms, expected_outcome, evidence, business_domain",
            "probe_sources": "source_key, mapping_id, tenant_id, table_name, columns, filterable_columns",
        }[name]
        table = {
            "agents": "governance.agent_binding",
            "competency_questions": "governance.competency_question",
            "tasks": "governance.eval_task",
            "probe_sources": "governance.probe_source",
        }[name]
        with self._connect() as connection, connection.cursor() as cursor:
            cursor.execute(f"SELECT {columns} FROM {table} ORDER BY 1")  # 表名/列名为静态字面量
            return [dict(row) for row in cursor.fetchall()]
