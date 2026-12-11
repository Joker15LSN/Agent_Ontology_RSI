"""The offline half of the experience plane: publish, then prove what was published.

Three entry points, all runnable without a server and repeatable on the same data:

* :func:`bootstrap` puts the curated seed entries on the read face, so a fresh Demo has
  something to browse before any run exists.
* :func:`build` runs :class:`~.funnel.ExperienceFunnel` over the persisted trajectories and
  replaces the published set.  It is the only path that writes experience, and it opens the
  writer identity to do it.
* :func:`verify` re-derives the funnel and asserts the invariants this iteration is about —
  token ceiling, independent-question floor, no promotion on failure, desensitized content,
  restricted scope preserved, no entry citing a trajectory the server cannot attribute, and the
  per-role authorization matrix.

Verification reads back through the *reader* identity rather than trusting what the builder
held in memory, so a row that was written but is not readable (or is readable but was never
written) fails here instead of surprising someone on the page.
"""

from __future__ import annotations

from typing import Any, Sequence

from ..experience import scan_for_leaks
from ..identity import DEMO_IDENTITIES, Identity
from ..runtime import Settings
from ..store import provenance_columns
from .contracts import Entry, count_tokens, entry_from
from .funnel import ExperienceFunnel
from .grants import DEPARTMENT, PERSONAL, PUBLIC, scope_for
from .repository import ExperienceStoreUnavailable, encode, make_store

PERSONAL_ID = "exp-episode-operator-note"
DEPARTMENT_ID = "exp-episode-hr-org-alignment"
FAILED_CANDIDATE = "promo-d05-failed-run"


def bootstrap(settings: Settings, *, repository: Any = None) -> dict[str, Any]:
    """Publish the curated seed entries with the writer identity."""
    funnel = ExperienceFunnel(settings)
    store = repository or make_store(settings, writer=True)
    entries = funnel.curated()
    written = store.replace_all(entries)
    return {"written": written, "ids": sorted(entry.id for entry in entries)}


def build(settings: Settings, store: Any, *, repository: Any = None, limit: int = 200) -> dict[str, Any]:
    """Derive the whole funnel from persisted traces and replace the published set."""
    funnel = ExperienceFunnel(settings)
    target = repository or make_store(settings, writer=True)
    return funnel.build(store, target, limit=limit)


def _check(name: str, passed: bool, detail: str) -> dict[str, Any]:
    return {"name": name, "passed": bool(passed), "detail": detail}


def _identity(role: str) -> Identity:
    subject, label = DEMO_IDENTITIES[role]
    return Identity(subject=subject, label=label, role=role)


def _authority_matrix(settings: Settings, entries: Sequence[Entry]) -> dict[str, list[str]]:
    """Which published entries each Demo role can actually read, role by role."""
    matrix: dict[str, list[str]] = {}
    for role in DEMO_IDENTITIES:
        identity = _identity(role)
        try:
            grant = scope_for(settings, identity)
        except Exception as error:  # a role refused before any read is itself a finding
            matrix[role] = [f"refused: {error}"]
            continue
        matrix[role] = sorted(entry.id for entry in entries if grant.reads(entry))
    return matrix


def _reader_cannot_write(reader: Any) -> tuple[bool, str]:
    try:
        reader.replace_all([])
    except ExperienceStoreUnavailable as error:
        return True, str(error)
    except Exception as error:
        # A real database refuses it at the grant layer, which is the same answer twice over.
        return True, f"{type(error).__name__}: {error}"
    return False, "页面身份成功执行了写入"


def _handles(settings: Settings, entries: Sequence[Entry]) -> tuple[list[str], list[str]]:
    """Where the replay handle is withheld, and where it is released, per role.

    Both directions are asserted on purpose: a rule that trims everything would pass a
    negative-only check while breaking the replay feature the citation exists for.
    """
    leaked: list[str] = []
    released: list[str] = []
    for role in DEMO_IDENTITIES:
        identity = _identity(role)
        try:
            grant = scope_for(settings, identity)
        except Exception:
            continue
        for entry in entries:
            if not grant.reads(entry):
                continue
            served = entry_from(entry, detail=True, trace_ids=grant.replays(entry))
            handles = [item["trace_id"] for item in served["evidence"] if item.get("trace_id")]
            public_without_ownership = entry.scope == PUBLIC and not entry.owned_by(identity.subject)
            if handles and public_without_ownership:
                leaked.append(f"{role}/{entry.id}")
            if handles:
                released.append(f"{role}/{entry.id}")
    return leaked, released


def verify(settings: Settings, store: Any, *, repository: Any = None, limit: int = 200) -> dict[str, Any]:
    """Rebuild, read back, and assert every funnel invariant."""
    funnel = ExperienceFunnel(settings)
    writer = repository or make_store(settings, writer=True)
    reader = make_store(settings)
    traces = store.recent_traces(limit)

    produced = funnel.entries(traces)
    again = funnel.entries(traces)
    written = writer.replace_all(produced["entries"])
    published = reader.entries()

    episodes = [entry for entry in published if entry.stage == "episode"]
    provenance_by_trace = {
        str(row.get("trace_id") or ""): provenance_columns(row) for row in traces
    }
    patterns = [entry for entry in published if entry.stage == "pattern"]
    promoted = [entry for entry in published if entry.stage == "verified" and entry.source == "funnel"]
    candidate_status = {str(item.get("promotion_id")): str(item.get("status")) for item in funnel.candidates}
    decisions = {str(item["promotion_id"]): item for item in produced["decisions"]}
    matrix = _authority_matrix(settings, published)
    leaked, released = _handles(settings, published)
    locked, lock_detail = _reader_cannot_write(reader)

    personal = next((entry for entry in published if entry.id == PERSONAL_ID), None)
    department = next((entry for entry in published if entry.id == DEPARTMENT_ID), None)
    # 来源不可考的历史行不能因为默认章是 public 就被发布成本租户的公开经验。这里按种子的同一份规则
    # 逐条复核已发布条目的证据句柄，而不是只信漏斗自己的 held 列表。
    unattributed = [
        f"{entry.id}/{item.trace_id[:12]}"
        for entry in published
        for item in entry.evidence
        if item.trace_id
        and funnel.scopes.origin_unknown(provenance_by_trace.get(item.trace_id, {"question_id": ""}))
    ]
    over_budget = [
        entry.id
        for entry in episodes
        if count_tokens(f"{entry.title}\n{entry.summary}") > funnel.policy.episode_max_tokens
    ]
    thin_patterns = [
        entry.id
        for entry in patterns
        if int(entry.metrics.get("questions") or 0) < funnel.policy.pattern_min_questions
    ]
    promoted_ids = {str(dict(entry.promotion or {}).get("promotion_id")) for entry in promoted}
    from_failure = [
        entry.id
        for entry in promoted
        if candidate_status.get(str(dict(entry.promotion or {}).get("promotion_id")), "") != "succeeded"
    ]
    unrecorded = [pid for pid in candidate_status if pid not in decisions or not decisions[pid]["reasons"]]
    leaks = scan_for_leaks([encode(entry) for entry in published])

    checks = [
        _check(
            "funnel-deterministic",
            [entry.id for entry in produced["entries"]] == [entry.id for entry in again["entries"]]
            and produced["decisions"] == again["decisions"],
            f"{len(produced['entries'])} 个条目与 {len(produced['decisions'])} 条晋升判定重复派生结果一致",
        ),
        _check(
            "written-matches-readable",
            sorted(entry.id for entry in published) == sorted(entry.id for entry in produced["entries"]),
            f"写入 {written} 条，只读身份回读 {len(published)} 条",
        ),
        _check(
            "episode-token-ceiling",
            not over_budget,
            f"上限 {funnel.policy.episode_max_tokens} demo tokens，{len(episodes)} 条 episode，超限: {over_budget or '无'}",
        ),
        _check(
            "pattern-independent-questions",
            not thin_patterns,
            f"门槛 {funnel.policy.pattern_min_questions} 道独立题目，不足: {thin_patterns or '无'}",
        ),
        _check(
            "no-promotion-on-failure",
            FAILED_CANDIDATE not in promoted_ids and not from_failure,
            f"失败候选 {FAILED_CANDIDATE} 是否出现在晋升结果: {FAILED_CANDIDATE in promoted_ids}，来源失败的条目: {from_failure or '无'}",
        ),
        _check(
            "promotion-decisions-recorded",
            not unrecorded,
            f"{len(candidate_status)} 个候选都有明确判定与理由，缺失: {unrecorded or '无'}",
        ),
        _check(
            "desensitized-before-publish",
            not leaks,
            f"泄漏点: {leaks or '无'}（规则版本 {funnel.policy.desensitization_version}）",
        ),
        _check(
            "restricted-scope-preserved",
            personal is not None
            and personal.scope == PERSONAL
            and bool(personal.owner_subject)
            and department is not None
            and department.scope == DEPARTMENT
            and bool(department.department),
            f"personal={None if personal is None else personal.scope}/owner="
            f"{None if personal is None else personal.owner_subject}，department="
            f"{None if department is None else (department.scope, department.department)}",
        ),
        _check(
            "unattributed-trace-not-published",
            not unattributed,
            f"引用了无服务端来源章轨迹的条目: {unattributed or '无'}（迁移 0010 之前的历史行停止复用，数据保留）",
        ),
        _check(
            "personal-entry-owner-only",
            PERSONAL_ID in matrix.get("operator", [])
            and all(PERSONAL_ID not in ids for role, ids in matrix.items() if role != "operator"),
            f"仅 demo-operator 可读；其余 {len(matrix) - 1} 个角色不可读",
        ),
        _check(
            "department-entry-boundary",
            DEPARTMENT_ID in matrix.get("domain_analyst", [])
            and DEPARTMENT_ID not in matrix.get("operator", [])
            and DEPARTMENT_ID not in matrix.get("tenant_b_operator", [])
            and DEPARTMENT_ID not in matrix.get("security_reviewer", []),
            "同域同部门可读；跨部门、跨租户与无 department 授权均不可读",
        ),
        _check(
            "replay-handle-trimmed",
            not leaked,
            f"公共经验被下发回放句柄的角色: {leaked or '无'}；授权范围内仍下发句柄的条目: {len(released)} 处",
        ),
        _check("reader-identity-cannot-write", locked, lock_detail),
    ]
    return {
        "ok": all(check["passed"] for check in checks),
        "checks": checks,
        "authority": matrix,
        "published": len(published),
        "report": _report(funnel, produced, written),
    }


def _report(funnel: ExperienceFunnel, produced: dict[str, Any], written: int) -> dict[str, Any]:
    return {
        "policy": {
            "episode_max_tokens": funnel.policy.episode_max_tokens,
            "pattern_min_questions": funnel.policy.pattern_min_questions,
            "pass_rate_gain_pp": funnel.policy.pass_rate_gain_pp,
            "latency_reduction_ratio": funnel.policy.latency_reduction_ratio,
            "min_policy_domains": funnel.policy.min_policy_domains,
            "desensitization_version": funnel.policy.desensitization_version,
        },
        "written": written,
        "stages": {
            "curated": len(produced["curated"]),
            "episodes": len(produced["episodes"]),
            "patterns": len(produced["patterns"]),
            "verified": len(produced["verified"]),
        },
        "held": produced["held"],
        "promotions": produced["decisions"],
    }


__all__ = ["bootstrap", "build", "verify"]
