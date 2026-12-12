"""发布账本双适配器：乐观修订、幂等重放与权重守恒在同一写入路径里落地。

四条不变量，两个适配器行为逐条对齐（内存供 selfcheck/单测，PostgreSQL 供 Compose）：

1. **修订号乐观锁**：``expected_revision`` 与行内 ``revision`` 不符即 409；PostgreSQL 侧
   最终写用 ``UPDATE ... WHERE revision = %(expected)s`` 做 CAS，并发下只有一个成功，
   另一个整笔事务回滚——两条行（候选与基线）要么一起变，要么都不变。
2. **身份先于重放**：``Idempotency-Key`` 命中时先核对可信身份——异身份重放是 403，
   同身份换体是 409，同身份同体才返回重放行。重放绝不向未授权身份泄漏有效结果。
3. **放行与门控同源**：绑定候选的发布在批准签批与权重上调的**写入事务内**重算证据
   绑定（候选未被拒/退役、最新门控判定为 pass、``reports_used`` 逐份仍在、基线侧对得上
   当前活跃稳定发布、发布包锚点齐备、兼容性未翻负），任一条不成立即 409 且零写入；
   否决与降权回退不受证据新鲜度阻挡。
4. **权重守恒**：稳定发布与灰度发布的权重之和恒为 100，配平对象是**当前稳定行**
   （原基线退役后不再拿它配平），由 ``_apply_weights`` 在单次写入里同时更新两行。
"""

from __future__ import annotations

import hashlib
import json
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Iterator, Mapping, Sequence

from ..runtime import Settings
from .contracts import (
    ROLLBACK_SOURCES,
    DecisionRequest,
    ReleaseConflict,
    ReleaseForbidden,
    ReleaseInvisible,
    ReleaseInvalid,
    RollbackRequest,
    RolloutRequest,
    decision_target,
    rollback_destination,
    rollout_target,
)
from .evidence import EvidenceIndex, binding_reasons, binding_view, lock_evidence_txn
from .grants import authorize_decision, authorize_rollback, authorize_rollout

RELEASE_COLUMNS = (
    "release_id",
    "title",
    "status",
    "revision",
    "weight_percent",
    "risk_tier",
    "candidate_id",
    "baseline_release_id",
    "assets_dir",
    "assets_version",
    "harness_version",
    "canary_questions",
    "anchors",
    "compatibility",
    "approvals",
)


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def body_hash(payload: dict[str, Any]) -> str:
    return hashlib.sha256(json.dumps(payload, sort_keys=True, ensure_ascii=False).encode()).hexdigest()[:16]


def _stable_peer(rows: Sequence[dict[str, Any]], target: dict[str, Any]) -> dict[str, Any] | None:
    """权重配平对象：当前活跃稳定行优先，注册基线只在没有稳定行时兜底。

    原基线被提升流程退役后仍拿它配平会把"退役行"拉回服务态、破坏守恒，
    因此稳定/灰度/回退都以**现在真正在服务的稳定发布**为配平对象。
    """
    stable = next((item for item in rows if item is not target and item["status"] == "stable"), None)
    if stable is not None:
        return stable
    wanted = target.get("baseline_release_id")
    if wanted:
        return next((item for item in rows if item["id"] == wanted and item is not target), None)
    return None


def _apply_weights(target: dict[str, Any], peer: dict[str, Any] | None, to_status: str, weight: int) -> None:
    """权重守恒的唯一变更处：目标与基线的状态/权重一起落定，修订号由写侧 bump。"""
    target["status"] = to_status
    target["weight_percent"] = weight
    if peer is None:
        return
    if to_status == "stable":
        peer["weight_percent"] = 0
        peer["status"] = "retired"
    elif to_status in ("canary", "rolled_back"):
        peer["weight_percent"] = 100 - weight


@dataclass
class _LedgerBase:
    """共享的业务次序：身份先于重放 → 授权 → 修订 → 状态机 → 事务内证据绑定 → 写入。

    子类只管行从哪来、往哪写，并提供一个 :class:`EvidenceIndex` 证据快照；
    ``require_evidence`` 标志把"批准/上调必须同源"下压到与 CAS 同一个事务。
    """

    def rows(self) -> list[dict[str, Any]]:
        raise NotImplementedError

    def evidence_index(self) -> EvidenceIndex | None:
        """当前证据账本快照；None 表示不可用（绑定行据此 fail-closed）。"""
        return None

    def get(self, release_id: str) -> dict[str, Any] | None:
        return next((row for row in self.rows() if row["id"] == release_id), None)

    def binding(self, row: dict[str, Any]) -> dict[str, Any]:
        return binding_view(row, self.evidence_index())

    def decide(
        self,
        release_id: str,
        request: DecisionRequest,
        *,
        actor: dict[str, Any],
        roles: Sequence[str],
        idempotency_key: str,
    ) -> tuple[dict[str, Any], bool]:
        payload = request.model_dump()
        row = self.get(release_id)
        if row is None:
            raise ReleaseInvisible(f"发布 {release_id} 不可见")
        replay = self._replay(row, idempotency_key, payload, actor)
        if replay is not None:
            return replay, True
        authorize_decision(row, roles, request.decision)
        self._check_revision(row, request.expected_revision)
        to_status = decision_target(str(row["status"]), request.decision)
        if to_status is None:  # authorize 已挡，防御性双保险
            raise ReleaseConflict(f"状态 {row['status']} 不接受 {request.decision}")
        weight = 0 if to_status == "rolled_back" else int(row.get("weight_percent") or 0)
        peer = _stable_peer(self.rows(), row) if to_status == "rolled_back" else None
        return (
            self._commit(
                row,
                peer,
                to_status=to_status,
                weight=weight,
                action=f"decision:{request.decision}",
                request=payload,
                actor=actor,
                idempotency_key=idempotency_key,
                note=request.reason,
                require_evidence=bool(row.get("candidate_id")) and request.decision == "approve",
            ),
            False,
        )

    def rollout(
        self,
        release_id: str,
        request: RolloutRequest,
        *,
        actor: dict[str, Any],
        roles: Sequence[str],
        idempotency_key: str,
    ) -> tuple[dict[str, Any], bool]:
        payload = request.model_dump()
        row = self.get(release_id)
        if row is None:
            raise ReleaseInvisible(f"发布 {release_id} 不可见")
        replay = self._replay(row, idempotency_key, payload, actor)
        if replay is not None:
            return replay, True
        authorize_rollout(row, roles)
        self._check_revision(row, request.expected_revision)
        if (row.get("scheduler_managed") and actor.get("role") != "release_controller"
                and request.weight_percent > int(row["weight_percent"])):
            raise ReleaseConflict("跨域候选只能由调度 Worker 在双签及观察期检查后上调权重")
        to_status = rollout_target(str(row["status"]), request.weight_percent)
        if to_status is None:
            raise ReleaseConflict(f"状态 {row['status']} 不允许放量到 {request.weight_percent}%")
        peer = _stable_peer(self.rows(), row)
        if peer is None and request.weight_percent < 100:
            raise ReleaseConflict("缺少稳定基线发布，权重守恒无法配平")
        return (
            self._commit(
                row,
                peer,
                to_status=to_status,
                weight=request.weight_percent,
                action=f"rollout:{request.weight_percent}",
                request=payload,
                actor=actor,
                idempotency_key=idempotency_key,
                note=request.reason,
                # 只挡"上调"：回退与降权是止血路径，不受证据新鲜度阻挡。
                require_evidence=bool(row.get("candidate_id"))
                and request.weight_percent > int(row.get("weight_percent") or 0),
            ),
            False,
        )

    def rollback(
        self,
        release_id: str,
        request: RollbackRequest,
        *,
        actor: dict[str, Any],
        roles: Sequence[str],
        idempotency_key: str,
        measured: Mapping[str, Any] | None = None,
    ) -> tuple[dict[str, Any], bool]:
        """迭代 8 §6.1 的授权一键回滚：当前在线发布下线，旧稳定包重新置为服务态。

        这是 ``RELEASE_TRANSITIONS`` 之外的**受控特权转移**（退役 → 稳定），因此只走这一个入口、
        只认 :data:`grants.ROLLBACK_ROLES`，并且把实测耗时随同两行的权重配平写进同一条审计记录——
        回滚动作与其证据是一个事实，不是两次可分离的写入。
        """
        payload = request.model_dump()
        row = self.get(release_id)
        if row is None:
            raise ReleaseInvisible(f"发布 {release_id} 不可见")
        replay = self._replay(row, idempotency_key, payload, actor)
        if replay is not None:
            return replay, True
        authorize_rollback(row, roles)
        self._check_revision(row, request.expected_revision)
        if str(row.get("status") or "") not in ROLLBACK_SOURCES:
            raise ReleaseConflict(f"状态 {row['status']} 不可回滚（仅 canary / stable 在服务态）")
        peer = rollback_destination(self.rows(), {**row, "target_release_id": request.target_release_id})
        if peer is None:
            raise ReleaseConflict("账本里没有可恢复的旧稳定发布包，回滚无处可落")
        if str(peer.get("status") or "") == "rejected":
            raise ReleaseConflict(f"目标发布 {peer['id']} 已被否决，不能作为回滚落点")
        return (
            self._commit(
                row,
                peer,
                to_status="rolled_back",
                weight=0,
                action="rollback",
                request=payload,
                actor=actor,
                idempotency_key=idempotency_key,
                note=request.reason,
                # 受控特权回填：回滚落点重新成为在线服务态，权重守恒由同一行写入配平。
                peer_status="stable",
                measured=dict(measured or {}),
            ),
            False,
        )

    def _check_revision(self, row: dict[str, Any], expected: int) -> None:
        if int(row.get("revision") or 0) != int(expected):
            raise ReleaseConflict(f"修订号过期：当前 {row.get('revision')}，请求期望 {expected}，请重读后重试")

    def _replay(
        self,
        row: dict[str, Any],
        key: str,
        payload: dict[str, Any],
        actor: dict[str, Any],
    ) -> dict[str, Any] | None:
        """重放必须先验身份：异身份 403（不返回任何有效结果）、同身份换体 409、同身份同体重放。"""
        digest = body_hash(payload)
        for entry in row.get("decisions") or []:
            if entry.get("idempotency_key") != key:
                continue
            entry_actor = entry.get("actor") or {}
            if (str(entry_actor.get("subject") or ""), str(entry_actor.get("role") or "")) != (
                str(actor.get("subject") or ""),
                str(actor.get("role") or ""),
            ):
                raise ReleaseForbidden("Idempotency-Key 属于另一次签名的操作，当前身份无权重放")
            if entry.get("body_hash") != digest:
                raise ReleaseConflict("Idempotency-Key 已用于不同的请求体")
            return row
        return None

    def _guard_evidence(self, row: dict[str, Any], index: EvidenceIndex | None) -> None:
        reasons = binding_reasons(row, index)
        if reasons:
            raise ReleaseConflict("发布放行与门控证据不同源，拒绝写入：" + "；".join(reasons))

    def _commit(
        self,
        row: dict[str, Any],
        peer: dict[str, Any] | None,
        *,
        to_status: str,
        weight: int,
        action: str,
        request: dict[str, Any],
        actor: dict[str, Any],
        idempotency_key: str,
        note: str,
        require_evidence: bool = False,
        peer_status: str | None = None,
        measured: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        raise NotImplementedError

    def _decision_rows(
        self,
        row: dict[str, Any],
        peer: dict[str, Any] | None,
        *,
        to_status: str,
        weight: int,
        action: str,
        request: dict[str, Any],
        actor: dict[str, Any],
        idempotency_key: str,
        note: str,
        peer_status: str | None = None,
        measured: dict[str, Any] | None = None,
    ) -> tuple[list[tuple[dict[str, Any], bool]], dict[str, Any], dict[str, Any]]:
        """计算两行的新值与决策/审计文档，供两个适配器共用（返回含 touched 列表）。"""
        snapshot_before = {str(item["id"]): int(item.get("revision") or 0) for item in filter_none(row, peer)}
        _apply_weights(row, peer, to_status, weight)
        if peer is not None and peer_status:
            # 回滚落点的状态回填是这条写入路径上唯一的状态机外特权（授权在 grants 里挡）。
            peer["status"] = peer_status
        stamp = _now_iso()
        digest = body_hash(request)
        # 行 ID 混入幂等键：同体重放走 UNIQUE(release_id, idempotency_key) 判定，
        # 新键再发同体是合法的第二次写入，不能被主键碰撞误判为冲突。
        row_digest = body_hash({"request": request, "key": idempotency_key})
        decision = {
            "id": f"dec_{row['id']}_{action}_{row_digest}",
            "release_id": str(row["id"]),
            "action": action,
            "actor": actor,
            "reason": note,
            "at": stamp,
            "idempotency_key": idempotency_key,
            "body_hash": digest,
            "from_revisions": snapshot_before,
            "revision_after": int(row.get("revision") or 0) + 1,
        }
        audit = {
            "id": f"aud_{row['id']}_{action}_{row_digest}",
            "release_id": str(row["id"]),
            "action": action,
            "actor": actor,
            "detail": {
                **request,
                "idempotency_key": idempotency_key,
                "from_revisions": snapshot_before,
                # 实测证据与动作同行落库：回滚耗时是"这次回滚"的一部分，不是另一次可分离的写入。
                **({"measured": measured} if measured else {}),
            },
            "at": stamp,
        }
        touched = [(row, True)]
        if peer is not None:
            touched.append((peer, False))
        return touched, decision, audit


def filter_none(*items: dict[str, Any] | None) -> list[dict[str, Any]]:
    return [item for item in items if item is not None]


# ---------------------------------------------------------------------------
# 内存适配器（selfcheck / 单测 / 无库回退）
# ---------------------------------------------------------------------------
@dataclass
class InMemoryReleaseLedger(_LedgerBase):
    release_rows: list[dict[str, Any]] = field(default_factory=list)
    # 证据快照三件套：与演化账本同源（内存模式下来自同一份版本化种子）。
    candidates: list[dict[str, Any]] = field(default_factory=list)
    gate_runs: list[dict[str, Any]] = field(default_factory=list)
    reports: list[dict[str, Any]] = field(default_factory=list)
    bundles: list[dict[str, Any]] = field(default_factory=list)

    def rows(self) -> list[dict[str, Any]]:
        return self.release_rows

    def evidence_index(self) -> EvidenceIndex:
        return EvidenceIndex(
            candidates=self.candidates,
            gate_runs=self.gate_runs,
            reports=self.reports,
            bundles=self.bundles,
            releases=self.release_rows,
        )

    def _commit(
        self,
        row: dict[str, Any],
        peer: dict[str, Any] | None,
        *,
        to_status: str,
        weight: int,
        action: str,
        request: dict[str, Any],
        actor: dict[str, Any],
        idempotency_key: str,
        note: str,
        require_evidence: bool = False,
        peer_status: str | None = None,
        measured: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if require_evidence:
            self._guard_evidence(row, self.evidence_index())
        touched, decision, audit = self._decision_rows(
            row, peer, to_status=to_status, weight=weight, action=action,
            request=request, actor=actor, idempotency_key=idempotency_key, note=note,
            peer_status=peer_status, measured=measured,
        )
        for item, is_target in touched:
            item["revision"] = int(item.get("revision") or 0) + 1
            item.setdefault("audit", []).append(
                audit if is_target else {**audit, "id": f"aud_{item['id']}_{decision['id']}", "release_id": item["id"], "action": f"weight-balance:{action}"}
            )
            if is_target:
                item.setdefault("decisions", []).append(decision)
        return row


# ---------------------------------------------------------------------------
# PostgreSQL 适配器（Compose；HTTP 写身份 demo_release，离线引导身份同表同规则）
# ---------------------------------------------------------------------------
@dataclass
class PostgresReleaseLedger(_LedgerBase):
    dsn: str

    @contextmanager
    def _connect(self) -> Iterator[Any]:
        import psycopg
        from psycopg.rows import dict_row

        with psycopg.connect(self.dsn, connect_timeout=5, row_factory=dict_row) as connection:
            yield connection

    def rows(self) -> list[dict[str, Any]]:
        columns = ", ".join(RELEASE_COLUMNS)
        with self._connect() as connection:
            stored = [dict(row) for row in connection.execute(
                f"""SELECT {columns}, EXISTS (
                        SELECT 1 FROM scheduler.setting
                        WHERE key = 'release_binding' AND value->>'candidate_release_id' = release_id
                    ) AS scheduler_managed
                    FROM versioncenter.release ORDER BY release_id"""
            ).fetchall()]
            decisions: dict[str, list[dict[str, Any]]] = {}
            for row in connection.execute(
                "SELECT release_id, document FROM versioncenter.release_decision ORDER BY created_at, id"
            ).fetchall():
                decisions.setdefault(str(row["release_id"]), []).append(dict(row["document"]))
            audits: dict[str, list[dict[str, Any]]] = {}
            for row in connection.execute(
                "SELECT release_id, document FROM versioncenter.release_audit ORDER BY created_at, id"
            ).fetchall():
                audits.setdefault(str(row["release_id"]), []).append(dict(row["document"]))
        out: list[dict[str, Any]] = []
        for item in stored:
            release_id = str(item.pop("release_id"))
            item["id"] = release_id
            item["decisions"] = decisions.get(release_id, [])
            item["audit"] = audits.get(release_id, [])
            out.append(item)
        return out

    def _read_evidence(self, connection: Any) -> EvidenceIndex:
        """在当前事务内复读证据五件套：时间升序，最新门控判定在最后。

        "提交前不翻面"由 :func:`~.evidence.lock_evidence_txn` 的同键事务级咨询锁保证——
        ``SELECT … FOR SHARE`` 需要 UPDATE 表权限，会把只读证据的发布身份挡在门外，
        咨询锁则不需要任何表权限。
        """
        candidates = [dict(row["document"]) for row in connection.execute(
            "SELECT document FROM evolution.candidate").fetchall()]
        gate_runs = [dict(row["document"]) for row in connection.execute(
            "SELECT document FROM evolution.gate_run ORDER BY created_at, id").fetchall()]
        reports = [dict(row["document"]) for row in connection.execute(
            "SELECT document FROM evolution.report").fetchall()]
        bundles = [dict(row) for row in connection.execute(
            "SELECT release_bundle_id, harness_version FROM app.release_bundle").fetchall()]
        releases = [
            {"id": str(row["release_id"]), "status": str(row["status"]), "harness_version": str(row["harness_version"] or "")}
            for row in connection.execute("SELECT release_id, status, harness_version FROM versioncenter.release").fetchall()
        ]
        return EvidenceIndex(candidates=candidates, gate_runs=gate_runs, reports=reports,
                             bundles=bundles, releases=releases)

    def evidence_index(self) -> EvidenceIndex:
        with self._connect() as connection:
            return self._read_evidence(connection)

    def _commit(
        self,
        row: dict[str, Any],
        peer: dict[str, Any] | None,
        *,
        to_status: str,
        weight: int,
        action: str,
        request: dict[str, Any],
        actor: dict[str, Any],
        idempotency_key: str,
        note: str,
        require_evidence: bool = False,
        peer_status: str | None = None,
        measured: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        expected = {str(item["id"]): int(item.get("revision") or 0) for item in filter_none(row, peer)}
        with self._connect() as connection:
            if require_evidence:
                # 绑定重算与 CAS 同事务：先锁住受影响的发布行，再持证据咨询锁复读——
                # 离线写侧（replay/gate --write）改证据的事务会排在同一把
                # pg_advisory_xact_lock 后面，批准/放量看到的证据到提交为止不会翻面；
                # 报告被换成不同内容（同 ID 换指纹）则直接被绑定判定挡下（T06 二轮阻塞 1/3）。
                connection.execute(
                    "SELECT release_id FROM versioncenter.release WHERE release_id = ANY(%(ids)s) FOR SHARE",
                    {"ids": [str(item["id"]) for item in filter_none(row, peer)]},
                )
                lock_evidence_txn(connection)
                self._guard_evidence(row, self._read_evidence(connection))
            touched, decision, audit = self._decision_rows(
                row, peer, to_status=to_status, weight=weight, action=action,
                request=request, actor=actor, idempotency_key=idempotency_key, note=note,
                peer_status=peer_status, measured=measured,
            )
            for item, _is_target in touched:
                hit = connection.execute(
                    """
                    UPDATE versioncenter.release
                    SET status = %(status)s, weight_percent = %(weight)s, revision = revision + 1
                    WHERE release_id = %(id)s AND revision = %(expected)s
                    RETURNING revision
                    """,
                    {"id": item["id"], "status": item["status"], "weight": int(item["weight_percent"]), "expected": expected[str(item["id"])]},
                ).fetchone()
                if hit is None:
                    raise ReleaseConflict(f"并发写入抢先：{item['id']} 修订号已变化")
            try:
                connection.execute(
                    """
                    INSERT INTO versioncenter.release_decision (id, release_id, action, idempotency_key, document)
                    VALUES (%(id)s, %(release_id)s, %(action)s, %(key)s, %(document)s)
                    """,
                    {"id": decision["id"], "release_id": decision["release_id"], "action": action, "key": idempotency_key, "document": json.dumps(decision, ensure_ascii=False)},
                )
            except Exception as error:  # UNIQUE (release_id, idempotency_key) 兜底
                if "duplicate key" in str(error):
                    raise ReleaseConflict("Idempotency-Key 已用于该发布的另一次写入") from error
                raise
            connection.execute(
                "INSERT INTO versioncenter.release_audit (id, release_id, action, document) VALUES (%(id)s, %(release_id)s, %(action)s, %(document)s)",
                {"id": audit["id"], "release_id": audit["release_id"], "action": audit["action"], "document": json.dumps(audit, ensure_ascii=False)},
            )
            for item, is_target in touched:
                if is_target:
                    continue
                peer_audit = {
                    **audit,
                    "id": f"aud_{item['id']}_{decision['id']}",
                    "release_id": str(item["id"]),
                    "action": f"weight-balance:{action}",
                }
                connection.execute(
                    "INSERT INTO versioncenter.release_audit (id, release_id, action, document) VALUES (%(id)s, %(release_id)s, %(action)s, %(document)s)",
                    {"id": peer_audit["id"], "release_id": peer_audit["release_id"], "action": peer_audit["action"], "document": json.dumps(peer_audit, ensure_ascii=False)},
                )
        for item, _is_target in touched:
            item["revision"] = expected[str(item["id"])] + 1
        row.setdefault("decisions", []).append(decision)
        return row


def make_ledger(settings: Settings, *, offline: bool = False) -> Any:
    """组合根：HTTP 与离线入口都走 PostgreSQL 账本（写入身份由迁移角色区分）。

    HTTP 用 ``release_database_url``（demo_release：versioncenter DML、无 evolution 写权），
    离线引导用 ``database_url``（属主链路）。没有 PostgreSQL 时回退内存种子，证据三件套
    与发布行同取一份版本化种子，selfcheck 与单测在同一套状态机上跑通。
    """
    if settings.store_backend == "postgres" and settings.release_database_url:
        dsn = settings.database_url if offline and settings.database_url else settings.release_database_url
        return PostgresReleaseLedger(dsn)
    seed = _seed_document(settings)
    return InMemoryReleaseLedger(
        release_rows=list(seed.releases) if seed else [],
        candidates=list(seed.candidates) if seed else [],
        gate_runs=list(seed.gate_runs) if seed else [],
        reports=list(seed.reports) if seed else [],
        bundles=list(seed.bundles) if seed else [],
    )


def _seed_document(settings: Settings) -> Any:
    from ..evolution_center.ledger import load_evolution_seed

    if not settings.evolution_seed_file.exists():
        return None
    return load_evolution_seed(settings)


def replay_guard(idempotency_key: str | None) -> str:
    if not idempotency_key or not idempotency_key.strip():
        raise ReleaseInvalid("POST 面必须携带 Idempotency-Key 头")
    return idempotency_key.strip()


__all__ = [
    "InMemoryReleaseLedger",
    "PostgresReleaseLedger",
    "RELEASE_COLUMNS",
    "body_hash",
    "make_ledger",
    "replay_guard",
]
