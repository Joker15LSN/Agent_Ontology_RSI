"""The funnel: persisted traces in, browsable experience out, with the gates in one place.

Four stages — ``Raw Trace → Episode → Pattern → Verified Experience`` — and each one is a
projection, never a request:

* an **Episode** is one desensitized run.  It reuses
  :func:`~agent_ontology_rsi.experience.build_record`, so the corpus rules and the funnel
  cannot drift apart, and it is clipped to the versioned ``episode_max_tokens`` ceiling.
* a **Pattern** is a regularity across *independent* questions.  The count that matters is
  distinct ``question_id`` values, not run count: four reruns of one question is still one
  observation, which is why ``pattern_min_questions`` is applied to the question set.
* a **Verified Experience** is a promotion decision made by :meth:`ExperienceFunnel.promotions`
  alone.  A candidate whose own run failed is never promoted however good its metrics look, a
  domain Skill must clear the pass-rate *or* latency gate, and a cross-domain Policy must have
  been validated in at least ``min_policy_domains`` domains.  A rejection keeps its reason in
  the report and the component stays at the Pattern stage, so an auditor sees the gate that
  fired rather than a missing row.

Only the questions the versioned seed declares are eligible at all: an unmapped ``question_id``
is held out rather than published with an invented scope, because the scope map — like every
other authority here — is server-side data, not something the funnel infers from a trace.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping, Sequence

from ..experience import REDACTION_VERSION, build_record, redact, scan_for_leaks
from ..runtime import EXPERIENCE_SEED_VERSION, Settings, load_versioned_document
from ..store import provenance_columns
from .contracts import Entry, Evidence, count_tokens
from .grants import DEPARTMENT, ExperienceScopes, PERSONAL, PUBLIC
from .repository import encode

TRACE_LABEL = "原始轨迹回放"
PATTERN_LABEL = "同域独立题目的复发记录"
# Narrowest first: a derived entry inherits the most restrictive scope among its members.
_SCOPE_ORDER = (PERSONAL, DEPARTMENT, PUBLIC)
# Fail-closed thresholds: a seed that omits a gate keeps the documented one rather than 0, which
# would silently publish every candidate.
DEFAULT_EPISODE_MAX_TOKENS = 600
DEFAULT_PATTERN_MIN_QUESTIONS = 3
DEFAULT_PASS_RATE_GAIN_PP = 8.0
DEFAULT_LATENCY_REDUCTION_RATIO = 0.2
DEFAULT_MIN_POLICY_DOMAINS = 2


def _number(raw: Mapping[str, Any], key: str, default: float) -> float:
    value = raw.get(key, default)
    return default if value is None else float(value)


def load_experience_seed(settings: Settings) -> dict[str, Any]:
    return load_versioned_document(
        settings.experience_seed_file,
        "experience_seed_version",
        EXPERIENCE_SEED_VERSION,
    )


@dataclass(frozen=True)
class Policy:
    """The versioned promotion thresholds — the only numbers the gates read."""

    episode_max_tokens: int
    pattern_min_questions: int
    require_success: bool
    pass_rate_gain_pp: float
    latency_reduction_ratio: float
    min_policy_domains: int
    desensitization_version: str

    @classmethod
    def from_seed(cls, seed: Mapping[str, Any]) -> "Policy":
        raw = dict(seed.get("policy") or {})
        promotion = dict(raw.get("promotion") or {})
        skill = dict(promotion.get("domain_skill") or {})
        cross_domain = dict(promotion.get("policy") or {})
        return cls(
            episode_max_tokens=int(raw.get("episode_max_tokens") or DEFAULT_EPISODE_MAX_TOKENS),
            pattern_min_questions=int(raw.get("pattern_min_questions") or DEFAULT_PATTERN_MIN_QUESTIONS),
            require_success=bool(promotion.get("require_success", True)),
            pass_rate_gain_pp=_number(skill, "pass_rate_gain_pp", DEFAULT_PASS_RATE_GAIN_PP),
            latency_reduction_ratio=_number(
                skill, "latency_reduction_ratio", DEFAULT_LATENCY_REDUCTION_RATIO
            ),
            min_policy_domains=int(cross_domain.get("min_domains") or DEFAULT_MIN_POLICY_DOMAINS),
            desensitization_version=str(raw.get("desensitization_version") or REDACTION_VERSION),
        )


def _narrowest(scopes: Sequence[str]) -> str:
    for scope in _SCOPE_ORDER:
        if scope in scopes:
            return scope
    return PUBLIC


def _fit(text: str, budget: int) -> str:
    """Keep the head of ``text`` inside ``budget`` demo tokens.

    Sentence-first so a clipped episode still reads; the character pass is the fallback for a
    single oversized sentence, and it is what makes the ceiling hold for any input.
    """
    budget = max(budget, 24)
    text = text.strip()
    if count_tokens(text) <= budget:
        return text
    for unit in ("。", "；", "，", " "):
        parts = text.split(unit)
        kept: list[str] = []
        used = 0
        for part in parts:
            piece = part + unit
            cost = count_tokens(piece)
            if used + cost > budget:
                break
            kept.append(piece)
            used += cost
        if kept:
            return "".join(kept).rstrip(unit).rstrip() + "…"
    cut = len(text)
    while cut > 1 and count_tokens(text[:cut] + "…") > budget:
        cut -= 8
    return text[:cut].rstrip() + "…"


def _p95(values: Sequence[float]) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = max(0, -(-len(ordered) * 95 // 100) - 1)
    return round(float(ordered[index]), 1)


def _tightest(*scopes: str | None) -> str | None:
    """The most restrictive of the declared scopes; ``None`` means nothing was declared.

    经验作用域只会因为更可信的证据而收紧，不会因为种子没写就放宽：题目声明的 public 遇上一条
    被盖章为 department 的轨迹时，episode 仍按 department 发布。不在枚举里的值按最严处理。
    """
    known = [str(scope) for scope in scopes if scope]
    if not known:
        return None
    return min(known, key=lambda item: _SCOPE_ORDER.index(item) if item in _SCOPE_ORDER else -1)


def _entry_from(raw: Mapping[str, Any]) -> Entry:
    evidence = tuple(
        Evidence(
            id=str(item.get("id") or ""),
            label=str(item.get("label") or ""),
            trace_id=(str(item["trace_id"]) if item.get("trace_id") else None),
        )
        for item in (raw.get("evidence") or [])
    )
    return Entry(
        id=str(raw["id"]),
        stage=str(raw.get("stage") or "episode"),  # type: ignore[arg-type]
        kind=str(raw.get("kind") or "episode"),
        title=str(raw.get("title") or ""),
        summary=str(raw.get("summary") or ""),
        domains=tuple(str(item) for item in (raw.get("domains") or [])),
        scope=str(raw.get("scope") or PUBLIC),  # type: ignore[arg-type]
        updated_at=str(raw.get("updated_at") or ""),
        tenant=str(raw.get("tenant") or ""),
        department=str(raw.get("department") or ""),
        owner_subject=str(raw.get("owner_subject") or ""),
        evidence=evidence,
        metrics=dict(raw.get("metrics") or {}),
        promotion=dict(raw["promotion"]) if raw.get("promotion") else None,
        status=str(raw.get("status") or "open"),
        source=str(raw.get("source") or "seed"),
    )


def _merge(*groups: Sequence[Entry]) -> list[Entry]:
    """First writer wins per id, so a curated entry is never overwritten by a derived one."""
    seen: dict[str, Entry] = {}
    for group in groups:
        for entry in group:
            seen.setdefault(entry.id, entry)
    return list(seen.values())


class ExperienceFunnel:
    """One funnel instance per offline command: versioned policy in, published entries out."""

    def __init__(self, settings: Settings, seed: Mapping[str, Any] | None = None) -> None:
        self.settings = settings
        self.seed = dict(seed or load_experience_seed(settings))
        self.policy = Policy.from_seed(self.seed)
        self.tenant = str(self.seed.get("tenant") or "")
        self.question_scopes = {
            str(key): str(value) for key, value in (self.seed.get("question_scopes") or {}).items()
        }
        self.question_domains = {
            str(key): [str(item) for item in (value or [])]
            for key, value in (self.seed.get("question_domains") or {}).items()
        }
        self.domain_departments = {
            str(key): str(value) for key, value in (self.seed.get("domain_departments") or {}).items()
        }
        # 受限域 → 归属部门：一次运行真实持有过这些域，它的轨迹就不是公开的（与回放判定同一份规则）。
        self.scopes = ExperienceScopes.from_seed(self.seed)
        # 已登记的业务域：归属部门表加上题面声明的域。晋升只认这里的域，重复声明不算两个域。
        self.registered_domains = {
            *self.domain_departments,
            *(domain for domains in self.question_domains.values() for domain in domains),
        }
        self.candidates = [dict(item) for item in (self.seed.get("promotion_candidates") or [])]

    def _desensitize(self, entry: Entry) -> Entry:
        """Scrub one entry's own text and state which rules fired, on the way into storage.

        The replay handle survives untouched: it is an identifier, and whether a caller is
        shown it is decided per read by :meth:`~.grants.ExperienceGrant.replays`, not here.
        """
        title, title_hits = redact(entry.title)
        summary, summary_hits = redact(entry.summary)
        hits = sorted(
            {
                *title_hits,
                *summary_hits,
                *(str(kind) for kind in (entry.metrics.get("redacted_kinds") or [])),
            }
        )
        return Entry(
            **{
                **entry.as_dict(),
                "domains": tuple(entry.domains),
                "title": title,
                "summary": summary,
                "evidence": tuple(
                    Evidence(id=item.id, label=redact(item.label)[0], trace_id=item.trace_id)
                    for item in entry.evidence
                ),
                "metrics": {
                    **dict(entry.metrics),
                    "redacted_kinds": hits,
                    "desensitization_version": self.policy.desensitization_version,
                    "tokens": count_tokens(f"{title}\n{summary}"),
                },
            }
        )

    # ---------------------------------------------------------------- stage: seed

    def curated(self) -> list[Entry]:
        """The hand-authored entries, desensitized like everything else.

        A curated entry is not trusted because a person wrote it: its text goes through the
        same rules, so ``experience-verify`` can assert that nothing published leaks.
        """
        return [self._desensitize(_entry_from(raw)) for raw in (self.seed.get("entries") or [])]

    # -------------------------------------------------------------- stage: episode

    def episodes(self, traces: Sequence[Mapping[str, Any]]) -> tuple[list[Entry], list[dict[str, Any]]]:
        """One desensitized episode per eligible run, plus the runs held out and why."""
        entries: list[Entry] = []
        held: list[dict[str, Any]] = []
        for row in traces:
            question_id = str(row.get("question_id") or "")
            trace_id = str(row.get("trace_id") or "")
            if not trace_id:
                held.append({"question_id": question_id, "reason": "轨迹缺少 trace_id，无法建立回放锚点"})
                continue
            provenance = provenance_columns(row)
            if provenance["tenant"] and provenance["tenant"] != self.tenant:
                # 运行属于谁的租户，是入库时服务端盖上去的，比题面声明更可信：另一租户的运行
                # ——哪怕它跑的是同一道题——也不会进本租户的经验库。
                held.append(
                    {
                        "question_id": question_id,
                        "trace_id": trace_id,
                        "reason": f"轨迹租户 {provenance['tenant']} 与经验发布租户 {self.tenant} 不一致，按租户隔离",
                    }
                )
                continue
            declared = self.question_scopes.get(question_id)
            if declared is None:
                # 种子没声明题目作用域就无从判定边界：轨迹自己的 public 章不能替代这份声明，
                # 否则一个未登记的题目会因为默认可见性而被发布。
                held.append(
                    {"question_id": question_id, "trace_id": trace_id, "reason": "题目未在版本化种子中声明经验作用域"}
                )
                continue
            if self.scopes.origin_unknown(provenance):
                # 迁移 0010 之前写入的迭代 5 轨迹既没有可信租户，也没有可信域，而题目声明又是公开：
                # 发布它等于把一次来源未知的运行并入本租户的公开经验，只能停止复用（数据本身保留）。
                held.append(
                    {
                        "question_id": question_id,
                        "trace_id": trace_id,
                        "reason": "轨迹缺少服务端来源章（迁移 0010 之前写入）且题目未声明受限边界，"
                        "无法确认可信租户与实际读取域，停止复用",
                    }
                )
                continue
            honoured, owner = self.scopes.boundary(
                question_id,
                stamped=provenance["visibility"],
                effective_domains=provenance["effective_domains"],
                stamped_department=provenance["owner_department"],
            )
            scope = honoured
            if scope == PERSONAL:
                # A personal run belongs to the subject who wrote it; the funnel publishes shared
                # experience only, and personal entries come from the seed.
                held.append(
                    {"question_id": question_id, "trace_id": trace_id, "reason": "个人作用域条目不由自动漏斗派生"}
                )
                continue
            record = build_record(row)
            declared = self.question_domains.get(question_id) or []
            # 域按这次运行**实际生效**的授权收窄：越权请求被拒的域不能算作这次验证过的域。
            domains = [domain for domain in declared if domain in provenance["effective_domains"]] or (
                declared if not provenance["effective_domains"] else []
            )
            title = _fit(str(record.get("prompt") or question_id), 60)
            answer = str(record.get("answer") or "").strip() or "（该运行没有可对外展示的最终答复）"
            summary = _fit(answer, self.policy.episode_max_tokens - count_tokens(title))
            succeeded = str(row.get("status") or "") == "succeeded"
            entries.append(
                self._desensitize(
                    Entry(
                        id=f"exp-episode-{trace_id[:12]}",
                        stage="episode",
                        kind="episode",
                        title=title,
                        summary=summary,
                        domains=tuple(domains),
                        scope=scope,  # type: ignore[arg-type]
                        updated_at=str(record.get("created_at") or ""),
                        tenant=provenance["tenant"] or self.tenant,
                        department=self._department_for(
                            domains,
                            scope=scope,
                            owner=owner,
                        ),
                        evidence=(Evidence(id=f"ev-{trace_id[:12]}", label=TRACE_LABEL, trace_id=trace_id),),
                        metrics={
                            "runs": 1,
                            "question_id": question_id,
                            "succeeded": 1 if succeeded else 0,
                            "pass_rate": 1.0 if succeeded else 0.0,
                            "p95_latency_ms": int(record.get("duration_ms") or 0),
                            # ``build_record`` already scrubbed the corpus text, so the funnel has to
                            # carry its rule list forward or the published entry would claim nothing fired.
                            "redacted_kinds": list(record.get("redacted_kinds") or []),
                        },
                        status=str(row.get("status") or "open"),
                        source="trace",
                    )
                )
            )
        return entries, held

    # --------------------------------------------------------------- stage: pattern

    def patterns(self, episodes: Sequence[Entry]) -> tuple[list[Entry], list[dict[str, Any]]]:
        """Cluster episodes by business domain; a cluster needs independent questions."""
        entries: list[Entry] = []
        held: list[dict[str, Any]] = []
        by_domain: dict[str, list[Entry]] = {}
        for entry in episodes:
            for domain in entry.domains or ("unknown",):
                by_domain.setdefault(domain, []).append(entry)
        for domain, members in sorted(by_domain.items()):
            questions = sorted({str(item.metrics.get("question_id") or "") for item in members} - {""})
            succeeded = [item for item in members if item.status == "succeeded"]
            if len(questions) < self.policy.pattern_min_questions:
                held.append(
                    {
                        "domain": domain,
                        "questions": questions,
                        "reason": f"独立题目 {len(questions)} 道，未达晋升 pattern 所需的 "
                        f"{self.policy.pattern_min_questions} 道",
                    }
                )
                continue
            if not succeeded:
                held.append({"domain": domain, "questions": questions, "reason": "该域没有成功的运行，不形成正向规律"})
                continue
            scope = _narrowest([item.scope for item in members])
            # 聚类的归属跟着证据走：成员都指向同一个部门时才继承它，否则回落到域表。
            clustered = sorted({item.department for item in members if item.department})
            owner = clustered[0] if len(clustered) == 1 else ""
            runs = sum(int(item.metrics.get("runs") or 0) for item in members)
            summary = _fit(
                f"{domain} 域在 {len(questions)} 道独立题目、{runs} 次运行中复现同一处理方式：{self._note(members)}。"
                "晋升依据只取成功运行；失败运行留在 episode 阶段作为反例。",
                self.policy.episode_max_tokens,
            )
            entries.append(
                self._desensitize(
                    Entry(
                        id=f"exp-pattern-{domain}",
                        stage="pattern",
                        kind="pattern",
                        title=f"{domain} 域：先复核强制口径再作答",
                        summary=summary,
                        domains=(domain,),
                        scope=scope,  # type: ignore[arg-type]
                        updated_at=max((item.updated_at for item in members), default=""),
                        tenant=self.tenant,
                        department=self._department_for([domain], scope=scope, owner=owner),
                        evidence=tuple(
                            Evidence(
                                id=f"ev-{domain}-{index}",
                                label=f"{item.id}｜{PATTERN_LABEL}",
                                # 卡片给出就能回放：比聚类边界更松的成员只留标签，
                                # 否则一张 department 卡会指向一条谁都能回放的轨迹。
                                trace_id=(
                                    item.evidence[0].trace_id
                                    if item.evidence and item.scope == scope
                                    else None
                                ),
                            )
                            for index, item in enumerate(members, start=1)
                        ),
                        metrics={
                            "questions": len(questions),
                            "question_ids": questions,
                            "runs": runs,
                            "succeeded_runs": len(succeeded),
                            "pass_rate": round(len(succeeded) / len(members), 3),
                            "p95_latency_ms": _p95(
                                [float(item.metrics.get("p95_latency_ms") or 0) for item in members]
                            ),
                            "episode_ids": [item.id for item in members],
                        },
                        status="open",
                        source="funnel",
                    )
                )
            )
        return entries, held

    # ------------------------------------------------------------- stage: verified

    def promotions(
        self,
        patterns: Sequence[Entry] = (),
        *,
        reference_date: str = "",
    ) -> tuple[list[Entry], list[dict[str, Any]]]:
        """Decide every candidate against the versioned gates; a rejection keeps its reason."""
        verified: list[Entry] = []
        decisions: list[dict[str, Any]] = []
        known: dict[str, Entry] = {}
        for entry in patterns:
            for domain in entry.domains:
                known.setdefault(domain, entry)
        for candidate in self.candidates:
            promotion_id = str(candidate.get("promotion_id") or "")
            target_kind = str(candidate.get("target_kind") or "domain_skill")
            domains = [str(item) for item in (candidate.get("domains") or [])]
            # 只有「去重后仍已登记」的域才算跨域验证：同一个域写两遍不构成第二个业务域。
            validated = sorted({domain for domain in domains if domain in self.registered_domains})
            unregistered = sorted(set(domains) - self.registered_domains)
            baseline = dict(candidate.get("baseline") or {})
            challenger = dict(candidate.get("candidate") or {})
            gain_pp = round(
                (float(challenger.get("pass_rate") or 0) - float(baseline.get("pass_rate") or 0)) * 100,
                1,
            )
            base_latency = float(baseline.get("p95_latency_ms") or 0)
            new_latency = float(challenger.get("p95_latency_ms") or 0)
            latency_drop = round((base_latency - new_latency) / base_latency, 3) if base_latency else 0.0
            blocked: list[str] = []
            if self.policy.require_success and str(candidate.get("status") or "") != "succeeded":
                blocked.append(f"候选运行为 {candidate.get('status')!r}：失败不得晋升")
            if not (
                gain_pp >= self.policy.pass_rate_gain_pp
                or latency_drop >= self.policy.latency_reduction_ratio
            ):
                blocked.append(
                    f"通过率 +{gain_pp}pp 未达 {self.policy.pass_rate_gain_pp}pp，"
                    f"延迟下降 {latency_drop:.0%} 未达 {self.policy.latency_reduction_ratio:.0%}"
                )
            if unregistered:
                blocked.append(f"验证域 {unregistered} 未在版本化种子中登记")
            if target_kind == "policy" and len(validated) < self.policy.min_policy_domains:
                blocked.append(
                    f"跨域策略需在 {self.policy.min_policy_domains} 个不同的已登记业务域验证，"
                    f"实际只有 {len(validated)} 个：{validated}"
                )
            backing = known.get(validated[0] if validated else (domains[0] if domains else "")) if domains else None
            decision = {
                "promotion_id": promotion_id,
                "target_kind": target_kind,
                "component": str(candidate.get("component") or ""),
                "domains": domains,
                "validated_domains": validated,
                "pass_rate_gain_pp": gain_pp,
                "latency_reduction_ratio": latency_drop,
                "pattern_backing": backing.id if backing else None,
                "promoted": not blocked,
                "reasons": blocked or [
                    f"通过率 +{gain_pp}pp，延迟下降 {latency_drop:.0%}，验证域 {'、'.join(validated)}"
                ],
            }
            decisions.append(decision)
            if blocked:
                continue
            scope = DEPARTMENT if target_kind == "domain_skill" else PUBLIC
            evidence = [
                Evidence(
                    id=f"ev-{promotion_id}",
                    label=f"离线成对评估 {promotion_id}（baseline vs candidate）",
                )
            ]
            if backing is not None:
                evidence.append(
                    Evidence(
                        id=f"ev-{promotion_id}-pattern",
                        label=f"线上经验佐证 {backing.id}",
                        trace_id=(
                            backing.evidence[0].trace_id
                            if backing.evidence and backing.scope == scope
                            else None
                        ),
                    )
                )
            verified.append(
                self._desensitize(
                    Entry(
                        id=f"exp-verified-{promotion_id}",
                        stage="verified",
                        kind=("policy" if target_kind == "policy" else "domain_skill"),
                        title=f"{target_kind} 晋升：{candidate.get('component') or promotion_id}",
                        summary=_fit(str(candidate.get("note") or ""), self.policy.episode_max_tokens),
                        domains=tuple(validated),
                        scope=scope,  # type: ignore[arg-type]
                        updated_at=str(candidate.get("promoted_at") or reference_date),
                        tenant=self.tenant,
                        department=self._department_for(
                            validated,
                            scope=scope,
                            owner=(backing.department if backing is not None else ""),
                        ),
                        evidence=tuple(evidence),
                        metrics={
                            "runs": int(backing.metrics.get("runs") or 0) if backing else 0,
                            "pass_rate": float(challenger.get("pass_rate") or 0),
                            "baseline_pass_rate": float(baseline.get("pass_rate") or 0),
                            "p95_latency_ms": new_latency,
                            "validated_domains": len(validated),
                            "pass_rate_gain_pp": gain_pp,
                            "latency_reduction_ratio": latency_drop,
                        },
                        promotion={
                            "promotion_id": promotion_id,
                            "candidate_component": str(candidate.get("component") or ""),
                            "candidate_component_version": str(candidate.get("component_version") or ""),
                            "baseline_pass_rate": float(baseline.get("pass_rate") or 0),
                            "baseline_p95_latency_ms": base_latency,
                            "candidate_pass_rate": float(challenger.get("pass_rate") or 0),
                            "candidate_p95_latency_ms": new_latency,
                            "validated_domains": validated,
                            "approved_by": str(candidate.get("approved_by") or "demo-evolution-funnel"),
                            "promoted_at": str(candidate.get("promoted_at") or reference_date),
                            "policy_version": EXPERIENCE_SEED_VERSION,
                            "desensitization_version": self.policy.desensitization_version,
                        },
                        status="verified",
                        source="funnel",
                    )
                )
            )
        return verified, decisions

    def _department_for(self, domains: Sequence[str], *, scope: str, owner: str = "") -> str:
        """Which department a department-scoped entry belongs to.

        ``owner`` is the owning department already stamped on the evidence: when a run tightened
        its own boundary because it really held restricted data, the data's owner wins over the
        domain table, so the entry and the trajectory behind it are readable by the same people.
        """
        if scope != DEPARTMENT:
            return ""
        if owner:
            return owner
        return self.domain_departments.get(domains[0], "") if domains else ""

    def _note(self, members: Sequence[Entry]) -> str:
        """The handling note behind a cluster, quoted from its newest member."""
        newest = max(members, key=lambda entry: entry.updated_at, default=None)
        text = (newest.summary.strip() if newest else "") or "取数前先绑定强制口径并对齐组织单元"
        return _fit(text, 120).rstrip("。")

    # ------------------------------------------------------------------ assembly

    def entries(self, traces: Sequence[Mapping[str, Any]] = ()) -> dict[str, Any]:
        """Run all four stages once and return the published set plus the gate report."""
        curated = self.curated()
        episodes, episode_holds = self.episodes(traces)
        patterns, pattern_holds = self.patterns(episodes)
        reference = max(
            [entry.updated_at for entry in (*curated, *patterns, *episodes)] or [""],
        )
        verified, decisions = self.promotions(patterns, reference_date=reference)
        published = _merge(curated, verified, patterns, episodes)
        published.sort(key=lambda item: item.updated_at, reverse=True)
        return {
            "entries": published,
            "curated": curated,
            "episodes": episodes,
            "patterns": patterns,
            "verified": verified,
            "decisions": decisions,
            "held": {"episodes": episode_holds, "patterns": pattern_holds},
        }

    def build(self, store: Any, repository: Any, *, limit: int = 200) -> dict[str, Any]:
        """Offline write path: derive, replace the published set, report what was decided."""
        produced = self.entries(store.recent_traces(limit))
        written = repository.replace_all(produced["entries"])
        return _report(produced, written, self.policy)


def _report(produced: Mapping[str, Any], written: int, policy: Policy) -> dict[str, Any]:
    entries = list(produced["entries"])
    return {
        "written": written,
        "policy": {
            "episode_max_tokens": policy.episode_max_tokens,
            "pattern_min_questions": policy.pattern_min_questions,
            "pass_rate_gain_pp": policy.pass_rate_gain_pp,
            "latency_reduction_ratio": policy.latency_reduction_ratio,
            "min_policy_domains": policy.min_policy_domains,
            "desensitization_version": policy.desensitization_version,
        },
        "stages": {
            "curated": len(produced["curated"]),
            "episodes": len(produced["episodes"]),
            "patterns": len(produced["patterns"]),
            "verified": len(produced["verified"]),
        },
        "promotions": list(produced["decisions"]),
        "held": dict(produced["held"]),
        "over_budget": [
            entry.id
            for entry in entries
            if entry.stage == "episode"
            and count_tokens(f"{entry.title}\n{entry.summary}") > policy.episode_max_tokens
        ],
        "leaks": scan_for_leaks([encode(entry) for entry in entries]),
    }


__all__ = [
    "ExperienceFunnel",
    "Policy",
    "load_experience_seed",
]
