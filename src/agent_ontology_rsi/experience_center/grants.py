"""Who may read which experience, decided from the server-side role table only.

The same versioned ``role_scopes`` that narrows a run's tools and domains also decides what
experience an identity browses: :func:`scope_for` reads it from the harness seed the kernel
itself loads, so a token that gained ``department`` experience scope for one run holds it for
the other, and no request field can widen either.  ``experience_scopes`` is the whole input —
a role the table omits, or lists without experience scope, is refused before any read runs.

The boundary a stored trajectory is honoured at is decided here too, from the experience seed:
:meth:`ExperienceScopes.boundary` is the one rule both the run that stamps a row and the read that
judges it apply, so a public question that really read another department's data cannot be replayed
by someone who may not see that department.  Rows carrying no stamp at all — written before the
provenance columns existed — are bounded by the question's declaration when the seed states one, and
otherwise :meth:`ExperienceScopes.origin_unknown` says so plainly, which stops them from being
replayed or published instead of letting a default ``public`` stand in for an origin.
"""

from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any, Mapping, Sequence

from ..identity import Identity
from ..runtime import (
    EXPERIENCE_SEED_VERSION,
    HARNESS_SEED_VERSION,
    Settings,
    load_versioned_document,
)
from .contracts import Entry, Scope, ScopeForbidden

PUBLIC = "public"
DEPARTMENT = "department"
PERSONAL = "personal"
# 一条轨迹的来源无从判断时读侧拿到的不是某个作用域，而是「不要复用」这个结论。
UNKNOWN_ORIGIN = "unknown"
# 越靠前越严；一条轨迹的边界取几个候选里最严的那一个。
_SCOPE_ORDER = (PERSONAL, DEPARTMENT, PUBLIC)


def tighter(first: str, second: str) -> str:
    """The stricter of two scopes; an empty candidate never widens the other."""
    candidates = [item for item in (first, second) if item]
    if not candidates:
        return PUBLIC
    return min(candidates, key=lambda item: _SCOPE_ORDER.index(item) if item in _SCOPE_ORDER else 0)


@dataclass(frozen=True)
class ExperienceScopes:
    """The boundary rules one versioned experience seed states.

    One object answers the questions that must never drift apart: what scope a finished run is
    stamped with, what scope an experience entry is published at, what scope a stored trajectory is
    replayed under, and whether a row states a trusted origin at all.  Reading the same seed maps in
    all four places is what keeps an entry's boundary and the evidence handle behind it the same
    boundary, and keeps a row written before the provenance columns existed from being published as
    this tenant's public experience just because its default stamp says ``public``.
    """

    question_scopes: Mapping[str, str]
    question_domains: Mapping[str, Sequence[str]]
    domain_departments: Mapping[str, str]
    restriction: Mapping[str, str]
    tenant: str

    @classmethod
    def from_seed(cls, seed: Mapping[str, Any]) -> "ExperienceScopes":
        return cls(
            question_scopes={
                str(key): str(value) for key, value in (seed.get("question_scopes") or {}).items()
            },
            question_domains={
                str(key): [str(item) for item in (value or [])]
                for key, value in (seed.get("question_domains") or {}).items()
            },
            domain_departments={
                str(key): str(value) for key, value in (seed.get("domain_departments") or {}).items()
            },
            restriction=domain_restriction(seed),
            tenant=str(seed.get("tenant") or ""),
        )

    def declared(self, question_id: str) -> str:
        """The scope a question declares: a floor for its runs, never a ceiling."""
        return self.question_scopes.get(question_id, PUBLIC)

    def governed(self, question_id: str) -> bool:
        """Whether the versioned seed states any boundary for this question at all."""
        return question_id in self.question_scopes or question_id in self.question_domains

    def origin_unknown(self, provenance: Mapping[str, Any]) -> bool:
        """Whether a row states no server-written origin and no seed fact bounds it either.

        迁移 0010 之前写入的行六列全空，默认章是 ``public``。那个章只说明当时还没有盖过章，既不证明
        这次运行只读了公开业务域，也不证明它是发布租户跑的：一次跨域运行读过的域、一个另一租户被拒的
        运行，都会以「本租户公开经验」的面目被回放过。所以未盖章节的题面声明就是唯一的可信依据：
        题目自己声明了非公开边界时按种子的域归属继续收紧（旧行仍可被归属边界内的人回放），声明公开
        时来源就是无从判断，只能停止复用。
        """
        if provenance.get("tenant") or provenance.get("owner_subject") or provenance.get("owner_role"):
            return False
        question_id = str(provenance.get("question_id") or "")
        return self.governed(question_id) and self.declared(question_id) == PUBLIC

    def readable_domains(self, question_id: str, effective_domains: Sequence[str]) -> list[str]:
        """What this trajectory is known to have read.

        A row stamped with ``effective_domains`` is judged on what the run really held.  A row
        without them predates migration ``0010``: for a question the seed already declares
        non-public the question's own domains are the best evidence left on the server side, while
        an unrecorded row of a public question keeps the open behaviour migration ``0010`` chose —
        nothing on the server says it read restricted data.
        """
        if effective_domains:
            return [str(item) for item in effective_domains]
        if self.declared(question_id) == PUBLIC:
            return []
        return list(self.question_domains.get(question_id, []))

    def boundary(
        self,
        question_id: str,
        *,
        stamped: str = "",
        effective_domains: Sequence[str] = (),
        stamped_department: str = "",
        exact_domains: bool = False,
    ) -> tuple[str, str]:
        """``(visibility, owning department)`` for one trajectory, from the strictest evidence there is.

        ``exact_domains`` says the caller already knows what the run held — the harness stamping its
        own row — so an empty list means *nothing*, not *unrecorded*.
        """
        domains = (
            [str(item) for item in effective_domains]
            if exact_domains
            else self.readable_domains(question_id, effective_domains)
        )
        owner = restricted_owner(self.restriction, domains)
        visibility = tighter(
            tighter(stamped or PUBLIC, DEPARTMENT if owner else ""),
            self.declared(question_id),
        )
        if visibility != DEPARTMENT:
            return visibility, ""
        department = owner or stamped_department
        if not department and domains:
            department = self.domain_departments.get(domains[0], "")
        return visibility, department


def domain_restriction(seed: Mapping[str, Any]) -> dict[str, str]:
    """受限业务域 → 归属部门：种子里只要有任一非公开题目落在某个域上，这个域的数据就不是公开的。

    只看题面声明会让一条公开题目因为读了组织/人力数据而对外可回放；实际读了什么由运行持有的
    授权域（``effective_domains``）说明，两者合起来才是这条轨迹的边界。
    """
    scopes = {str(key): str(value) for key, value in (seed.get("question_scopes") or {}).items()}
    domains = {
        str(key): [str(item) for item in (value or [])]
        for key, value in (seed.get("question_domains") or {}).items()
    }
    owners = {str(key): str(value) for key, value in (seed.get("domain_departments") or {}).items()}
    restricted = {
        domain
        for question, items in domains.items()
        for domain in items
        if scopes.get(question, PUBLIC) != PUBLIC
    }
    return {domain: str(owners.get(domain) or "") for domain in restricted}


def restricted_owner(restriction: Mapping[str, str], domains: Sequence[str]) -> str:
    """The department the data behind these domains belongs to, or empty when nothing restricted is held."""
    return next((restriction[domain] for domain in domains if domain in restriction), "")


@lru_cache(maxsize=4)
def _shipped_scopes(seed_file: str) -> ExperienceScopes:
    return ExperienceScopes.from_seed(
        load_versioned_document(
            Path(seed_file),
            "experience_seed_version",
            EXPERIENCE_SEED_VERSION,
        )
    )


def shipped_scopes(settings: Settings) -> ExperienceScopes:
    """The boundary rules of the seed this process ships with."""
    return _shipped_scopes(str(settings.experience_seed_file))


def publishing_tenant(settings: Settings) -> str:
    """The tenant the release publishes experience under: the only one an anonymous read may reach."""
    return shipped_scopes(settings).tenant


def honoured_trace_visibility(settings: Settings, provenance: Mapping[str, Any]) -> str:
    """The scope a stored trajectory is judged at, whichever write-time stamp it carries.

    :data:`UNKNOWN_ORIGIN` is returned instead of a scope when the row states no origin the server
    can trust and its question declares nothing restrictive either — that row is not public content,
    it is unattributable content, and the difference decides an anonymous request.
    """
    scopes = shipped_scopes(settings)
    if scopes.origin_unknown(provenance):
        return UNKNOWN_ORIGIN
    visibility, _ = scopes.boundary(
        str(provenance.get("question_id") or ""),
        stamped=str(provenance.get("visibility") or ""),
        effective_domains=[str(item) for item in (provenance.get("effective_domains") or ())],
        stamped_department=str(provenance.get("owner_department") or ""),
    )
    return visibility


@dataclass(frozen=True)
class ExperienceGrant:
    """One identity's authority over the experience plane."""

    subject: str
    role: str
    tenant: str
    department: str
    scopes: tuple[Scope, ...]

    def reads(self, entry: Entry) -> bool:
        if entry.tenant and entry.tenant != self.tenant:
            return False
        if entry.scope not in self.scopes:
            return False
        if entry.scope == PERSONAL:
            # A personal entry stays with the person who wrote it, desensitized or not.
            return entry.owned_by(self.subject)
        if entry.scope == DEPARTMENT:
            return bool(entry.department) and entry.department == self.department
        return True

    def replays(self, entry: Entry) -> bool:
        """Whether this caller is handed the trace identifier behind a citation.

        Public experience is browsable by design, so its citations are trimmed to labels;
        a replay handle is released only for content inside the caller's own boundary.  The
        read check is part of the answer rather than an assumption about the caller: a handle
        must never be released for an entry this identity could not open.
        """
        return self.reads(entry) and (entry.scope != PUBLIC or entry.owned_by(self.subject))

    def reads_trace(
        self,
        provenance: Mapping[str, Any],
        settings: Settings | None = None,
    ) -> bool:
        """Whether this identity may replay one stored trajectory, from its own write-time scope.

        Same boundary as :meth:`reads`, decided against the columns the run itself was stamped
        with: another tenant's run, a department the caller is not in, or a personal note that is
        not theirs is refused even when the caller already holds the ``trace_id``.  With the seed
        available the stamp is only a floor — :meth:`ExperienceScopes.boundary` tightens it by the
        restricted domains the run held and by the question's declared scope, so a row written
        before either existed is still bounded by the versioned seed.  A row that bounds to nothing
        because it states no origin at all is refused for everyone: not being provably someone else's
        is not the same as being this tenant's public experience.
        """
        tenant = str(provenance.get("tenant") or "")
        if tenant and tenant != self.tenant:
            # 别的租户跑出来的轨迹，哪怕默认章是 public，也不是本租户的公开经验：
            # 一次在他租户下被拒的运行不能被当作本租户的公开样本回放。
            return False
        stamped = str(provenance.get("visibility") or PUBLIC)
        department = str(provenance.get("owner_department") or "")
        if settings is not None:
            scopes = shipped_scopes(settings)
            if scopes.origin_unknown(provenance):
                # 来源无从判断的迭代 5 历史行，谁都不能靠"知道 trace_id"复用：它没有可考的租户，
                # 也没有可考的域，任何身份拿到它都是在读一份自己无法负责的内容。
                return False
            stamped, derived = scopes.boundary(
                str(provenance.get("question_id") or ""),
                stamped=stamped,
                effective_domains=[str(item) for item in (provenance.get("effective_domains") or ())],
                stamped_department=department,
            )
            department = department or derived
        if stamped == PERSONAL:
            return self.subject == str(provenance.get("owner_subject") or "")
        if stamped == DEPARTMENT:
            return DEPARTMENT in self.scopes and bool(department) and department == self.department
        return PUBLIC in self.scopes

    def describe(self) -> dict[str, Any]:
        return {
            "subject": self.subject,
            "role": self.role,
            "tenant": self.tenant,
            "department": self.department,
            "experience_scopes": list(self.scopes),
        }


def role_entry(role: str, role_scopes: Sequence[Mapping[str, Any]]) -> Mapping[str, Any] | None:
    return next((item for item in role_scopes if item.get("role") == role), None)


def scope_for(settings: Settings, identity: Identity) -> ExperienceGrant:
    """Identity in, experience authority out; no authority without a role entry."""
    seed = load_versioned_document(
        settings.harness_seed_file,
        "harness_seed_version",
        HARNESS_SEED_VERSION,
    )
    entry = role_entry(identity.role, seed.get("role_scopes") or [])
    scopes = tuple(str(item) for item in (entry or {}).get("experience_scopes") or [])
    if not scopes:
        raise ScopeForbidden(f"角色 {identity.role!r} 未获得任何经验作用域，无法浏览经验库")
    return ExperienceGrant(
        subject=identity.subject,
        role=identity.role,
        tenant=str((entry or {}).get("tenant") or ""),
        department=str((entry or {}).get("department") or ""),
        scopes=scopes,  # type: ignore[arg-type]
    )


__all__ = [
    "DEPARTMENT",
    "ExperienceGrant",
    "ExperienceScopes",
    "PERSONAL",
    "PUBLIC",
    "UNKNOWN_ORIGIN",
    "domain_restriction",
    "honoured_trace_visibility",
    "publishing_tenant",
    "restricted_owner",
    "role_entry",
    "scope_for",
    "shipped_scopes",
    "tighter",
]
