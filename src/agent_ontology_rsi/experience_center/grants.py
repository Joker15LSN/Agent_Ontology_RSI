"""Who may read which experience, decided from the server-side role table only.

The same versioned ``role_scopes`` that narrows a run's tools and domains also decides what
experience an identity browses: :func:`scope_for` reads it from the harness seed the kernel
itself loads, so a token that gained ``department`` experience scope for one run holds it for
the other, and no request field can widen either.  ``experience_scopes`` is the whole input —
a role the table omits, or lists without experience scope, is refused before any read runs.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping, Sequence

from ..identity import Identity
from ..runtime import HARNESS_SEED_VERSION, Settings, load_versioned_document
from .contracts import Entry, Scope, ScopeForbidden

PUBLIC = "public"
DEPARTMENT = "department"
PERSONAL = "personal"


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


__all__ = ["DEPARTMENT", "ExperienceGrant", "PERSONAL", "PUBLIC", "role_entry", "scope_for"]
