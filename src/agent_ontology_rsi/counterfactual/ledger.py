"""迭代 7 反事实评测账本：版本化案例种子 + 内存/PostgreSQL 两个适配器共用一套读面与运行状态机。

与 :mod:`evolution_center.ledger` 同一分工，且沿用同一套凭据隔离：

* **案例是版本化素材，不是请求参数**。``cases()`` 读的是镜像里的 ``counterfactual-v1.json``
  （PostgreSQL 侧同样从种子解构，库里不复制一份可能漂移的题集）；HTTP 只提交 ``case_id``，
  标准答案、Oracle 指令、阈值、门控结果都留在这条读面之后；
* **运行行是离线链写、在线读**。写侧只有 ``demo_evolution``（0016 迁移授权），在线 API 身份
  即使被要求跑离线写命令也会在这里显式拒绝并指向 runner 服务，而不是回退到 ``demo_app``；
* **投影在读写两侧同一收口**。落账前 :func:`public_row` 抹掉题项级判分明细
  （``checks`` / ``authoritative`` / ``drift_values`` / 答复正文），:func:`contracts.projection_for`
  再按共享响应体取字段——两层都成立，接口才不可能漏出盲测值。

``claim_next`` 用 ``FOR UPDATE SKIP LOCKED`` + 心跳把一次运行交给唯一的离线执行者；
心跳超时的行由 :meth:`abandon_stale` 落到 ``failed``，不会永远占着队列（调度与重试预算属迭代 8）。
"""

from __future__ import annotations

import json
import secrets
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Iterator, Mapping, Sequence

from ..runtime import COUNTERFACTUAL_SEED_VERSION, Settings, load_versioned_document
from .contracts import (
    CELLS,
    DEVIATION_KINDS,
    ORACLE_BY_ID,
    PRESET_KINDS,
    RCA_LAYER_IDS,
    RUN_STATES,
    RUN_TRANSITIONS,
    CaseUnavailable,
    InvalidMatrix,
    LedgerUnavailable,
    RunConflict,
    RunForbidden,
    may_run_transition,
)
from .oracle import intervention_patch, policy_feasibility

# 心跳超过这个秒数即视为执行者已失联（一次性任务被杀、容器重启等）。
RUN_STALE_SECONDS = 900


def execution_row(
    case: Mapping[str, Any],
    *,
    snapshot: Mapping[str, Any],
    harness_views: Mapping[str, Mapping[str, Any]],
    statistics: Mapping[str, Any] | None = None,
    authority: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """案例行 + 文档级共用登记 = 执行视图。

    案例只声明 ``axes`` 引用哪个轴视图；快照、Harness 轴取值、统计口径与判定权威在文档顶层登记一次、
    三个案例共用。复制进每个案例会漂移，而"四格锚点不一致"正是漂移的表现形式，所以只在读取时合并、
    不回写种子。案例级同名键仍可覆盖（逐案例调阈值时用）。
    """
    merged = dict(case)
    merged["snapshot"] = dict(merged.get("snapshot") or snapshot)
    views = {key: dict(value) for key, value in harness_views.items()}
    views.update({key: dict(value) for key, value in (merged.get("harness_views") or {}).items()})
    merged["harness_views"] = views
    for key, shared in (("statistics", statistics), ("authority", authority)):
        row = dict(shared or {})
        row.update(dict(merged.get(key) or {}))
        merged[key] = row
    return merged


@dataclass(frozen=True)
class SeedDocument:
    """版本化预置案例的解构：案例、格轴视图、快照与判定口径。"""

    raw: Mapping[str, Any]

    @property
    def version(self) -> str:
        return str(self.raw.get("counterfactual_seed_version") or "")

    @property
    def cases(self) -> list[dict[str, Any]]:
        return [dict(row) for row in self.raw.get("cases") or []]

    def case(self, case_id: str) -> dict[str, Any]:
        for row in self.cases:
            if str(row.get("id")) == case_id:
                return execution_row(
                    row,
                    snapshot=self.snapshot,
                    harness_views=self.harness_views,
                    statistics=self.statistics,
                    authority=self.authority,
                )
        raise CaseUnavailable(f"未登记的预置案例: {case_id}")

    @property
    def statistics(self) -> dict[str, Any]:
        return dict(self.raw.get("statistics") or {})

    @property
    def snapshot(self) -> dict[str, Any]:
        return dict(self.raw.get("snapshot") or {})

    @property
    def harness_views(self) -> dict[str, Any]:
        return {str(key): dict(value) for key, value in (self.raw.get("harness_views") or {}).items()}

    @property
    def authority(self) -> dict[str, Any]:
        return dict(self.raw.get("authority") or {})


def load_counterfactual_seed(settings: Settings) -> SeedDocument:
    document = load_versioned_document(
        settings.counterfactual_seed_file,
        "counterfactual_seed_version",
        COUNTERFACTUAL_SEED_VERSION,
    )
    return SeedDocument(raw=document)


def audit_seed(seed: SeedDocument) -> list[str]:
    """种子的结构性自检：返回问题清单（空清单即通过），供 bootstrap/CI 直接断言。"""
    problems: list[str] = []
    if not seed.cases:
        problems.append("种子未登记任何预置案例")
    if not seed.harness_views:
        problems.append("种子未登记 Harness 轴视图")
    for view, declared in seed.harness_views.items():
        for key in ("release_bundle_id", "assets_dir", "assets_version", "harness_version"):
            if not declared.get(key):
                problems.append(f"{view} 轴视图缺 {key}")
    if not seed.snapshot.get("data_snapshot"):
        problems.append("种子未声明只读快照（四格必须钉住同一份冻结投影）")
    seen_cases: set[str] = set()
    for case in seed.cases:
        case_id = str(case.get("id") or "")
        if not case_id:
            problems.append("存在缺 id 的案例行")
            continue
        if case_id in seen_cases:
            problems.append(f"案例 id 重复: {case_id}")
        seen_cases.add(case_id)
        if str(case.get("preset_kind") or "") not in PRESET_KINDS:
            problems.append(f"{case_id} 的 preset_kind 未登记: {case.get('preset_kind')}")
        questions = [dict(row) for row in case.get("questions") or []]
        if len(questions) < 2:
            problems.append(f"{case_id} 至少需要 2 道预置题才能构成配对样本")
        seen_questions: set[str] = set()
        for question in questions:
            qid = str(question.get("id") or "")
            if not qid or not question.get("base_question_id"):
                problems.append(f"{case_id} 的题目缺 id/base_question_id")
                continue
            if qid in seen_questions:
                problems.append(f"{case_id} 题目 id 重复: {qid}")
            seen_questions.add(qid)
            layer = question.get("expected_layer")
            # 期望层可以是单一层，也可以按格声明（同一预置缺陷在 O0 侧与 O1 侧的可见首偏离本就不同）。
            declared = sorted(str(value) for value in layer.values()) if isinstance(layer, Mapping) else [str(layer or "")]
            for item in declared:
                if item and item not in RCA_LAYER_IDS:
                    problems.append(f"{case_id}/{qid} 的期望层 {item} 不在七层之内")
            if isinstance(layer, Mapping):
                stray = sorted(set(layer) - set(CELLS) - {"*"})
                if stray:
                    problems.append(f"{case_id}/{qid} 的期望层按格声明出现了非格键: {stray}")
            for fault in question.get("faults") or []:
                kind = str(fault.get("kind") or "")
                if kind not in DEVIATION_KINDS:
                    problems.append(f"{case_id}/{qid} 的故障类型未登记: {kind}")
                bad_cells = sorted({str(item) for item in fault.get("cells") or CELLS} - set(CELLS))
                if bad_cells:
                    problems.append(f"{case_id}/{qid} 故障声明了非法格: {bad_cells}")
        for plan in case.get("interventions") or []:
            spec = ORACLE_BY_ID.get(str(plan.get("id") or ""))
            if spec is None:
                problems.append(f"{case_id} 引用了未登记的 Oracle id: {plan.get('id')}")
                continue
            if str(plan.get("cell") or "A") not in CELLS:
                problems.append(f"{case_id}/{plan.get('id')} 探针格取值非法: {plan.get('cell')}")
            named = str(plan.get("ontology_view") or "")
            if named and named not in (case.get("ontology_views") or {}):
                problems.append(f"{case_id}/{plan.get('id')} 换轴指向未登记的本体视图 {named}")
            # 探针的取值要能在真实接缝上装配：越界的压缩预算会让这条探针每题每次都在内核装配处崩，
            # 看起来像"注入无效"，所以装载阶段先按内核构造器的定义域预检一次。
            component, patch = intervention_patch(str(spec["operator"]), plan.get("injected"))
            reason = policy_feasibility(component, patch)
            if reason:
                problems.append(f"{case_id}/{plan.get('id')} 的策略补丁不可装配：{reason}")
            for cell in CELLS:
                axes = dict((case.get("axes") or {}).get(f"axis_{cell}") or {})
                if not axes.get("ontology") or not axes.get("harness"):
                    problems.append(f"{case_id} 缺 axis_{cell} 取值")
                    break
                if axes.get("ontology") not in (case.get("ontology_views") or {}):
                    problems.append(f"{case_id} axis_{cell} 指向未登记的本体视图 {axes.get('ontology')}")
                    break
                if axes.get("harness") not in seed.harness_views:
                    problems.append(f"{case_id} axis_{cell} 指向未登记的 Harness 视图 {axes.get('harness')}")
                    break
    return problems


def public_row(row: Mapping[str, Any]) -> dict[str, Any]:
    """落账前的抹密：题项只留判定结论与证据引用，不留判分明细、盲测读数与答复正文。"""
    out = dict(row)
    items = out.get("items")
    if isinstance(items, Mapping):
        out["items"] = {
            cell: [
                {
                    "question_id": str(item.get("question_id")),
                    "seed": item.get("seed"),
                    "cell": str(item.get("cell") or cell),
                    "passed": bool(item.get("passed")),
                    "terminal": str(item.get("terminal") or ""),
                    "trace_id": item.get("trace_id"),
                    "duration_ms": item.get("duration_ms"),
                    "token_cost": item.get("token_cost"),
                    "cluster": item.get("cluster"),
                    "faults": list(item.get("faults") or []),
                    "observed_values": dict(item.get("observed_values") or {}),
                }
                for item in rows
            ]
            for cell, rows in items.items()
        }
    matrix = out.get("matrix")
    if isinstance(matrix, Sequence):
        out["matrix"] = [dict(cell) for cell in matrix]
    return out


# 案例列表允许公开的名称字段。判分素材（题项、真值读数、Oracle 指令、期望层）不在其中——
# 它们只有 ``case()`` 这条离线读面会取，HTTP 侧拿不到。
PUBLIC_CASE_FIELDS = ("id", "title", "domains", "can_run")


def public_case_row(row: Mapping[str, Any]) -> dict[str, Any]:
    return {key: row.get(key) for key in PUBLIC_CASE_FIELDS if key in row}


def _new_run_id(case_id: str) -> str:
    return f"cfr-{str(case_id).lower()}-{datetime.now(UTC).strftime('%Y%m%d%H%M%S')}-{secrets.token_hex(3)}"


def _guard_idempotent_reuse(
    existing: Mapping[str, Any],
    *,
    case_id: str,
    subject: str,
    tenant: str,
) -> None:
    """幂等键属于按下它的那个人：换身份复用即 403，且不改写、不外泄对方的受理单。

    顺序是这里的安全属性——先认主体再比案例，否则 409 的 detail 会把别人的 ``case_id``
    说给一个无权读它的调用方（``RunConflict`` 的文案里带着案例 id）。
    """
    if str(existing.get("subject") or "") != str(subject or ""):
        raise RunForbidden("Idempotency-Key 属于另一次签名的提交，当前身份无权重放")
    if tenant and str(existing.get("tenant") or "") not in ("", str(tenant)):
        raise RunForbidden("Idempotency-Key 属于另一租户的提交，当前身份无权重放")
    if str(existing.get("case_id")) != str(case_id):
        raise RunConflict(f"幂等键已用于另一个案例: {existing.get('case_id')}")


# ---------------------------------------------------------------------------
# 内存适配器：离线自检与无库路径
# ---------------------------------------------------------------------------
@dataclass
class InMemoryCounterfactualLedger:
    cases: list[dict[str, Any]] = field(default_factory=list)
    run_rows: dict[str, dict[str, Any]] = field(default_factory=dict)
    order: list[str] = field(default_factory=list)
    reports: list[dict[str, Any]] = field(default_factory=list)
    writer: bool = True
    # 受理面（提交一个已登记 case_id → 一条 queued 运行）与评测写面（状态推进、落报告）
    # 是两条不同的边界：前者是任务单要求页面能走的受控入口，后者只在离线链里可用。
    submit: bool = True
    statistics: dict[str, Any] = field(default_factory=dict)
    authority: dict[str, Any] = field(default_factory=dict)
    snapshot: dict[str, Any] = field(default_factory=dict)
    harness_views: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_seed(
        cls,
        seed: SeedDocument,
        *,
        writer: bool = True,
        submit: bool | None = None,
    ) -> InMemoryCounterfactualLedger:
        return cls(
            cases=seed.cases,
            statistics=seed.statistics,
            authority=seed.authority,
            snapshot=seed.snapshot,
            harness_views=seed.harness_views,
            writer=writer,
            submit=writer if submit is None else submit,
        )

    # ---- 读面 ---------------------------------------------------------- #
    def cases_public(self) -> list[dict[str, Any]]:
        return [public_case_row(row) for row in self.cases]

    def case(self, case_id: str) -> dict[str, Any]:
        for row in self.cases:
            if str(row.get("id")) == case_id:
                return execution_row(
                    row,
                    snapshot=self.snapshot,
                    harness_views=self.harness_views,
                    statistics=self.statistics,
                    authority=self.authority,
                )
        raise CaseUnavailable(f"未登记的预置案例: {case_id}")

    def statistics_for(self, case_id: str) -> dict[str, Any]:
        merged = dict(self.statistics)
        merged.update(dict((self.case(case_id).get("statistics") or {})))
        return merged

    def authority_for(self, case_id: str) -> dict[str, Any]:
        merged = dict(self.authority)
        merged.update(dict((self.case(case_id).get("authority") or {})))
        return merged

    def runs(self, *, case_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        rows = [self.run_rows[key] for key in self.order]
        if case_id:
            rows = [row for row in rows if row.get("case_id") == case_id]
        return [dict(row) for row in rows[-limit:][::-1]]

    def run(self, run_id: str) -> dict[str, Any] | None:
        row = self.run_rows.get(run_id)
        return dict(row) if row else None

    def by_idempotency(self, key: str) -> dict[str, Any] | None:
        for run_id in reversed(self.order):
            row = self.run_rows[run_id]
            if row.get("idempotency_key") == key:
                return dict(row)
        return None

    def cell_reports(self, run_id: str) -> list[dict[str, Any]]:
        return [dict(row) for row in self.reports if row.get("run_id") == run_id]

    # ---- 受控写面（离线入口） -------------------------------------------- #
    def _guard_writer(self) -> None:
        if not self.writer:
            raise LedgerUnavailable("只读反事实身份不能写入账本")

    def _guard_submit(self) -> None:
        if not (self.writer or self.submit):
            raise LedgerUnavailable("当前反事实身份不受理运行登记")

    def create_run(
        self,
        case_id: str,
        *,
        idempotency_key: str,
        subject: str,
        tenant: str = "",
    ) -> tuple[dict[str, Any], bool]:
        self._guard_submit()
        case = self.case(case_id)
        if not bool(case.get("can_run", True)):
            raise CaseUnavailable(f"案例 {case_id} 未开放运行")
        existing = self.by_idempotency(idempotency_key)
        if existing is not None:
            _guard_idempotent_reuse(existing, case_id=case_id, subject=subject, tenant=tenant)
            return existing, False
        row = {
            "id": _new_run_id(case_id),
            "case_id": str(case_id),
            "preset_kind": str(case.get("preset_kind") or ""),
            "domains": list(case.get("domains") or []),
            "status": "queued",
            "subject": subject,
            "tenant": tenant,
            "idempotency_key": idempotency_key,
            "created_at": datetime.now(UTC).isoformat(),
            "updated_at": datetime.now(UTC).isoformat(),
            "matrix": [],
            "notes": ["运行已受理，等待离线执行者领取"],
        }
        self.run_rows[row["id"]] = row
        self.order.append(row["id"])
        return dict(row), True

    def claim_next(self, *, worker: str) -> dict[str, Any] | None:
        self._guard_writer()
        for run_id in self.order:
            row = self.run_rows[run_id]
            if row.get("status") == "queued":
                row["status"] = "running"
                row["worker"] = worker
                row["heartbeat_at"] = time.time()
                row["updated_at"] = datetime.now(UTC).isoformat()
                return dict(row)
        return None

    def transition(self, run_id: str, to: str, **fields: Any) -> dict[str, Any]:
        self._guard_writer()
        row = self.run_rows.get(run_id)
        if row is None:
            raise InvalidMatrix(f"运行 {run_id} 不在账本内")
        current = str(row.get("status") or "queued")
        if current != to:
            if not may_run_transition(current, to):
                raise RunConflict(f"运行状态机不允许 {current} → {to}")
            row["status"] = to
        row.update(fields)
        row["updated_at"] = datetime.now(UTC).isoformat()
        return dict(row)

    def heartbeat(self, run_id: str) -> None:
        self._guard_writer()
        row = self.run_rows.get(run_id)
        if row is not None:
            row["heartbeat_at"] = time.time()

    def abandon_stale(self, *, older_than: float = RUN_STALE_SECONDS) -> list[str]:
        self._guard_writer()
        now = time.time()
        abandoned: list[str] = []
        for run_id in self.order:
            row = self.run_rows[run_id]
            if row.get("status") != "running":
                continue
            if now - float(row.get("heartbeat_at") or 0) <= older_than:
                continue
            self.transition(run_id, "failed", error="离线执行者心跳超时，运行被回收", failures=[{"id": "worker_lost", "detail": "心跳超时"}])
            abandoned.append(run_id)
        return abandoned

    def record_cell_report(self, run_id: str, report: Mapping[str, Any]) -> None:
        self._guard_writer()
        row = {"run_id": run_id, **dict(report)}
        # 以 report_id 为主键重写，归属随最新一次运行迁移：旧运行再复核即读到"报告缺失"，
        # 这正是"重跑后不得沿用旧门控结论"的存储层依据（与 PostgreSQL 分支同一语义）。
        self.reports = [old for old in self.reports if old.get("id") != row.get("id")]
        self.reports.append(row)


# ---------------------------------------------------------------------------
# PostgreSQL 适配器：schema counterfactual，读走只读身份、写走离线身份
# ---------------------------------------------------------------------------
@dataclass
class PostgresCounterfactualLedger:
    dsn: str
    seed: SeedDocument
    writer: bool = False
    submit: bool = False

    @classmethod
    def connect(
        cls,
        dsn: str,
        seed: SeedDocument,
        *,
        writer: bool = False,
        submit: bool | None = None,
    ) -> PostgresCounterfactualLedger:
        return cls(dsn=dsn, seed=seed, writer=writer, submit=writer if submit is None else submit)

    @contextmanager
    def _connect(self) -> Iterator[Any]:
        import psycopg
        from psycopg.rows import dict_row

        with psycopg.connect(self.dsn, connect_timeout=5, row_factory=dict_row) as connection:
            yield connection

    def _guard_writer(self) -> None:
        if not self.writer:
            raise LedgerUnavailable("只读反事实身份不能写入账本")

    def _guard_submit(self) -> None:
        if not (self.writer or self.submit):
            raise LedgerUnavailable("当前反事实身份不受理运行登记")

    # ---- 读面（案例来自版本化种子；库里只有运行事实） ------------------- #
    def cases_public(self) -> list[dict[str, Any]]:
        return [public_case_row(row) for row in self.seed.cases]

    def case(self, case_id: str) -> dict[str, Any]:
        return self.seed.case(case_id)

    def statistics_for(self, case_id: str) -> dict[str, Any]:
        merged = dict(self.seed.statistics)
        merged.update(dict((self.seed.case(case_id).get("statistics") or {})))
        return merged

    def authority_for(self, case_id: str) -> dict[str, Any]:
        merged = dict(self.seed.authority)
        merged.update(dict((self.seed.case(case_id).get("authority") or {})))
        return merged

    def runs(self, *, case_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        sql = "SELECT document FROM counterfactual.run"
        params: dict[str, Any] = {"limit": int(limit)}
        if case_id:
            sql += " WHERE case_id = %(case_id)s"
            params["case_id"] = case_id
        sql += " ORDER BY created_at DESC LIMIT %(limit)s"
        with self._connect() as connection:
            rows = connection.execute(sql, params).fetchall()
        return [dict(row["document"]) for row in rows]

    def run(self, run_id: str) -> dict[str, Any] | None:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT document FROM counterfactual.run WHERE run_id = %(id)s",
                {"id": run_id},
            ).fetchone()
        return dict(row["document"]) if row else None

    def by_idempotency(self, key: str) -> dict[str, Any] | None:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT document FROM counterfactual.run WHERE idempotency_key = %(key)s",
                {"key": key},
            ).fetchone()
        return dict(row["document"]) if row else None

    def cell_reports(self, run_id: str) -> list[dict[str, Any]]:
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT document FROM counterfactual.cell_report WHERE run_id = %(id)s ORDER BY cell",
                {"id": run_id},
            ).fetchall()
        return [dict(row["document"]) for row in rows]

    # ---- 受控写面（离线入口） -------------------------------------------- #
    def create_run(
        self,
        case_id: str,
        *,
        idempotency_key: str,
        subject: str,
        tenant: str = "",
    ) -> tuple[dict[str, Any], bool]:
        self._guard_submit()
        case = self.case(case_id)
        if not bool(case.get("can_run", True)):
            raise CaseUnavailable(f"案例 {case_id} 未开放运行")
        row = {
            "id": _new_run_id(case_id),
            "case_id": str(case_id),
            "preset_kind": str(case.get("preset_kind") or ""),
            "domains": list(case.get("domains") or []),
            "status": "queued",
            "subject": subject,
            "tenant": tenant,
            "idempotency_key": idempotency_key,
            "created_at": datetime.now(UTC).isoformat(),
            "updated_at": datetime.now(UTC).isoformat(),
            "matrix": [],
            "notes": ["运行已受理，等待离线执行者领取"],
        }
        with self._connect() as connection:
            connection.execute(
                """
                INSERT INTO counterfactual.run (run_id, case_id, status, idempotency_key, subject, document, created_at)
                VALUES (%(id)s, %(case_id)s, 'queued', %(key)s, %(subject)s, %(document)s, now())
                ON CONFLICT (idempotency_key) DO NOTHING
                """,
                {
                    "id": row["id"],
                    "case_id": row["case_id"],
                    "key": idempotency_key,
                    "subject": subject,
                    "document": json.dumps(row, ensure_ascii=False),
                },
            )
            stored = connection.execute(
                "SELECT document FROM counterfactual.run WHERE idempotency_key = %(key)s",
                {"key": idempotency_key},
            ).fetchone()
        document = dict(stored["document"]) if stored else row
        created = str(document.get("id")) == row["id"]
        if not created:
            _guard_idempotent_reuse(document, case_id=case_id, subject=subject, tenant=tenant)
        return document, created

    def claim_next(self, *, worker: str) -> dict[str, Any] | None:
        self._guard_writer()
        now = datetime.now(UTC).isoformat()
        with self._connect() as connection:
            row = connection.execute(
                """
                SELECT run_id FROM counterfactual.run
                WHERE status = 'queued'
                ORDER BY created_at
                FOR UPDATE SKIP LOCKED
                LIMIT 1
                """,
            ).fetchone()
            if row is None:
                return None
            # document 里的 status 必须与列同步：transition 以文档状态为准，读到陈旧的
            # "queued" 会让 running → completed 被状态机拒为非法起点。
            document = connection.execute(
                """
                UPDATE counterfactual.run
                SET status = 'running', heartbeat_at = now(), updated_at = now(),
                    document = document || jsonb_build_object(
                        'worker', %(worker)s::text, 'status', 'running', 'updated_at', %(now)s::text)
                WHERE run_id = %(id)s
                RETURNING document
                """,
                {"worker": worker, "id": row["run_id"], "now": now},
            ).fetchone()
        return dict(document["document"])

    def transition(self, run_id: str, to: str, **fields: Any) -> dict[str, Any]:
        self._guard_writer()
        with self._connect() as connection:
            row = connection.execute(
                "SELECT document FROM counterfactual.run WHERE run_id = %(id)s FOR UPDATE",
                {"id": run_id},
            ).fetchone()
            if row is None:
                raise InvalidMatrix(f"运行 {run_id} 不在账本内")
            document = dict(row["document"])
            current = str(document.get("status") or "queued")
            if current != to:
                if not may_run_transition(current, to):
                    raise RunConflict(f"运行状态机不允许 {current} → {to}")
                document["status"] = to
            document.update(fields)
            document["updated_at"] = datetime.now(UTC).isoformat()
            connection.execute(
                "UPDATE counterfactual.run SET status = %(status)s, document = %(document)s, updated_at = now() WHERE run_id = %(id)s",
                {
                    "status": document["status"],
                    "document": json.dumps(document, ensure_ascii=False),
                    "id": run_id,
                },
            )
        return document

    def heartbeat(self, run_id: str) -> None:
        self._guard_writer()
        with self._connect() as connection:
            connection.execute(
                "UPDATE counterfactual.run SET heartbeat_at = now(), updated_at = now() WHERE run_id = %(id)s",
                {"id": run_id},
            )

    def abandon_stale(self, *, older_than: float = RUN_STALE_SECONDS) -> list[str]:
        self._guard_writer()
        with self._connect() as connection:
            rows = connection.execute(
                """
                SELECT run_id FROM counterfactual.run
                WHERE status = 'running' AND heartbeat_at < now() - make_interval(secs => %(secs)s)
                FOR UPDATE SKIP LOCKED
                """,
                {"secs": float(older_than)},
            ).fetchall()
        abandoned: list[str] = []
        for row in rows:
            self.transition(
                str(row["run_id"]),
                "failed",
                error="离线执行者心跳超时，运行被回收",
                failures=[{"id": "worker_lost", "detail": "心跳超时"}],
            )
            abandoned.append(str(row["run_id"]))
        return abandoned

    def record_cell_report(self, run_id: str, report: Mapping[str, Any]) -> None:
        self._guard_writer()
        row = {"run_id": run_id, **dict(report)}
        with self._connect() as connection:
            connection.execute(
                """
                INSERT INTO counterfactual.cell_report (report_id, run_id, cell, document)
                VALUES (%(id)s, %(run_id)s, %(cell)s, %(document)s)
                ON CONFLICT (report_id) DO UPDATE SET run_id = EXCLUDED.run_id, cell = EXCLUDED.cell, document = EXCLUDED.document
                """,
                {
                    "id": str(row["id"]),
                    "run_id": run_id,
                    "cell": str(row.get("side") or row.get("cell") or ""),
                    "document": json.dumps(row, ensure_ascii=False),
                },
            )


def make_counterfactual_ledger(settings: Settings, *, writer: bool = False) -> Any:
    """组合根：读侧用只读身份，写侧只用离线演化凭据；无库时回退内存种子。

    与迭代 6 同一条 credential 边界：``ONTOLOGY_EVOLUTION_DATABASE_URL`` 只在 runner/bootstrap
    一次性服务里注入，在线 API 进程即便被要求写也会在这里拿到带指引的错误。
    在线身份保留**受理能力**（向 ``counterfactual.run`` 追加一行 queued，字段全由服务端生成），
    因为任务单要求页面能把已登记 case_id 投到受控入口；状态推进与报告落账仍然只有离线身份可做，
    数据库侧对应 0016 的授权差集（``demo_release`` 对 run 只有 SELECT+INSERT，对 cell_report 只有 SELECT）。
    """
    if not settings.counterfactual_seed_file.exists():
        raise LedgerUnavailable(f"反事实案例种子缺失: {settings.counterfactual_seed_file}")
    seed = load_counterfactual_seed(settings)
    problems = audit_seed(seed)
    if problems:
        raise LedgerUnavailable("预置案例种子未通过结构自检: " + "；".join(problems[:4]))
    if settings.store_backend == "postgres":
        if writer:
            if not settings.evolution_database_url:
                raise LedgerUnavailable(
                    "离线反事实写侧需要 ONTOLOGY_EVOLUTION_DATABASE_URL（demo_evolution）："
                    "运行/API 身份不持有评测写凭据，请在 counterfactual-runner 一次性服务里执行本命令。",
                )
            return PostgresCounterfactualLedger(settings.evolution_database_url, seed, writer=True)
        if settings.release_database_url:
            return PostgresCounterfactualLedger(settings.release_database_url, seed, writer=False, submit=True)
    return InMemoryCounterfactualLedger.from_seed(seed, writer=writer, submit=True)


__all__ = [
    "PUBLIC_CASE_FIELDS",
    "RUN_STALE_SECONDS",
    "InMemoryCounterfactualLedger",
    "PostgresCounterfactualLedger",
    "SeedDocument",
    "audit_seed",
    "execution_row",
    "load_counterfactual_seed",
    "make_counterfactual_ledger",
    "public_case_row",
    "public_row",
]
