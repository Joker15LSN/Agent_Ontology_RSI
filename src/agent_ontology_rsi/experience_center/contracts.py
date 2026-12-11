"""Experience funnel contract: one entry, four stages, and the shapes the page reads.

The funnel is ``Raw Trace → Episode → Pattern → Verified Experience``.  Everything the
workbench may ask for is described here: :class:`Entry` is the stored document,
:class:`ExperienceSummary` / :class:`ExperienceDetail` are the two response shapes of the
HTTP face, and :func:`entry_from` projects one onto the other.  The status vocabulary
(401 / 403 / 404 / 422) and the token estimator are imported from the ontology read
contract rather than restated, so a client sees the same failure semantics and the same
``demo-tokens-v1`` ceiling on both read planes.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal, Mapping

from pydantic import BaseModel, ConfigDict, Field, JsonValue

from ..ontology.contracts import (
    InvalidFilter,
    OntologyFailure,
    ScopeForbidden,
    TargetUnavailable,
    bounded_int,
    count_tokens,
)

Stage = Literal["episode", "pattern", "verified"]
Scope = Literal["public", "department", "personal"]
STAGES: tuple[Stage, ...] = ("episode", "pattern", "verified")
SCOPES: tuple[Scope, ...] = ("public", "department", "personal")
DEFAULT_LIMIT = 20
MAX_LIMIT = 100


@dataclass(frozen=True)
class Evidence:
    """One citation of an experience entry.

    ``trace_id`` is the replay handle, and it is *nullable by design*: a public entry is
    trimmed server-side to its label, and only a caller authorized for the originating run
    is handed the identifier that resolves it.
    """

    id: str
    label: str
    trace_id: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {"id": self.id, "label": self.label, "trace_id": self.trace_id}


@dataclass(frozen=True)
class Entry:
    """One stored experience entry, before authorization trims it."""

    id: str
    stage: Stage
    kind: str
    title: str
    summary: str
    domains: tuple[str, ...]
    scope: Scope
    updated_at: str
    tenant: str = ""
    department: str = ""
    owner_subject: str = ""
    evidence: tuple[Evidence, ...] = ()
    metrics: Mapping[str, Any] = field(default_factory=dict)
    promotion: Mapping[str, Any] | None = None
    status: str = "open"
    source: str = "seed"

    def owned_by(self, subject: str) -> bool:
        return bool(self.owner_subject) and self.owner_subject == subject

    def as_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "stage": self.stage,
            "kind": self.kind,
            "title": self.title,
            "summary": self.summary,
            "domains": list(self.domains),
            "scope": self.scope,
            "updated_at": self.updated_at,
            "tenant": self.tenant,
            "department": self.department,
            "owner_subject": self.owner_subject,
            "evidence": [item.as_dict() for item in self.evidence],
            "metrics": dict(self.metrics),
            "promotion": dict(self.promotion) if self.promotion else None,
            "status": self.status,
            "source": self.source,
        }


class ExperienceSummary(BaseModel):
    """The list-row shape: enough to browse, nothing that needs an authorization check."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    id: str
    stage: Stage
    title: str
    summary: str
    domains: list[str] = Field(default_factory=list)
    scope: Scope
    updated_at: str


class ExperienceDetail(ExperienceSummary):
    """One entry in full: evidence, metrics and the promotion decision behind it."""

    evidence: list[dict[str, JsonValue]] = Field(default_factory=list)
    metrics: dict[str, JsonValue] = Field(default_factory=dict)
    promotion: dict[str, JsonValue] | None = None


def entry_from(entry: Entry, *, detail: bool, trace_ids: bool) -> dict[str, Any]:
    """Project a stored entry onto what this caller is allowed to see.

    Trimming happens here rather than in the route so the list and the detail face cannot
    disagree, and so an unauthorized caller loses the replay handle itself — not just the
    document it points at.
    """
    body: dict[str, Any] = {
        "id": entry.id,
        "stage": entry.stage,
        "title": entry.title,
        "summary": entry.summary,
        "domains": list(entry.domains),
        "scope": entry.scope,
        "updated_at": entry.updated_at,
    }
    if detail:
        body["evidence"] = [
            {**item.as_dict(), "trace_id": item.trace_id if trace_ids else None}
            for item in entry.evidence
        ]
        body["metrics"] = dict(entry.metrics)
        body["promotion"] = dict(entry.promotion) if entry.promotion else None
    return body


__all__ = [
    "DEFAULT_LIMIT",
    "Entry",
    "Evidence",
    "ExperienceDetail",
    "ExperienceSummary",
    "InvalidFilter",
    "MAX_LIMIT",
    "SCOPES",
    "STAGES",
    "Scope",
    "ScopeForbidden",
    "Stage",
    "TargetUnavailable",
    "bounded_int",
    "count_tokens",
    "entry_from",
    "OntologyFailure",
]
