"""The ontology read contract shared by PostgreSQL, the MCP gateway and the workbench.

Everything a caller must know to read the Demo ontology lives in this module:
the :class:`Scope` a request is executed under, the ``{version, slice}`` envelope
every result carries, the result shapes, the failure modes the HTTP layer maps to
status codes, and the token budget the interface promises.  ``reader.py`` puts the
read rules behind :class:`OntologyReader`; the two adapters (versioned seed and
PostgreSQL) and all three consumers import only what is here.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Literal, Sequence

from pydantic import BaseModel, ConfigDict, Field, JsonValue

EntityKind = Literal["business_object", "business_attribute", "business_metric", "domain_concept"]
Track = Literal["authoritative", "adaptive"]
RelationType = Literal["association", "hierarchy", "composition", "equivalence", "derivation"]

# Declared ceilings of the shared contract (spec §2.2).  A response never exceeds
# its ceiling: the reader trims to fit rather than truncating mid-record.
# Manifest and browse ceilings are the spec's; the resolve ceiling is the Demo's
# backstop behind the concept/depth caps, so one detail panel stays bounded too.
TOKEN_CEILINGS = {"manifest": 800, "browse": 1500, "resolve": 6000}

# ``demo-tokens-v1``: one token per CJK character, per ASCII word run, and per
# remaining non-space character.  Counted over the serialized JSON, so the
# estimator is a deliberate upper bound on tiktoken ``cl100k_base`` (measured in
# README); the runtime path therefore never needs a vocab download.
_TOKEN_PATTERN = re.compile(r"[぀-ヿ一-鿿㐀-䶿]|[A-Za-z0-9_]+|[^\sA-Za-z0-9_]")


def count_tokens(payload: Any) -> int:
    """Tokens of one response body under ``demo-tokens-v1``."""
    text = (
        payload
        if isinstance(payload, str)
        else json.dumps(payload, ensure_ascii=False, separators=(",", ":"), default=str)
    )
    return len(_TOKEN_PATTERN.findall(text))


class OntologyFailure(Exception):
    """Base of the read interface's failure modes; ``status`` is the HTTP code."""

    status = 500

    def __init__(self, detail: str) -> None:
        super().__init__(detail)
        self.detail = detail


class ScopeForbidden(OntologyFailure):
    """The verified identity holds no permission for this read (HTTP 403)."""

    status = 403


class TargetUnavailable(OntologyFailure):
    """Unknown or not-readable target: one code for both (HTTP 404)."""

    status = 404


class InvalidFilter(OntologyFailure):
    """A filter parameter is malformed or outside the authorized catalog (HTTP 422)."""

    status = 422


@dataclass(frozen=True)
class Slice:
    """The bitemporal window a read was answered under: ``[valid_from, valid_to)`` at ``as_of``.

    ``as_of`` is business time, ``known_at`` is system time.  Both default to the
    trusted Demo clock, resolved once per request by ``scope.resolve_scope``.
    """

    as_of: datetime
    known_at: datetime

    def payload(self) -> dict[str, str]:
        return {"as_of": _iso(self.as_of), "known_at": _iso(self.known_at)}


def _iso(moment: datetime) -> str:
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc).isoformat()


@dataclass(frozen=True)
class Scope:
    """Server-resolved authority for one read: who, in which tenant, over which domains.

    No field is ever taken from a request body or query string — the workbench
    chooses a *slice*, never an identity.
    """

    subject: str
    role: str
    tenant_id: str
    domains: tuple[str, ...]
    ontology_ver: str
    slice: Slice
    acl_tags: tuple[str, ...] = ()

    def may_read(self, domain: str) -> bool:
        return domain in self.domains

    def as_guc(self) -> dict[str, str]:
        """Session-scoped values the PostgreSQL row-level-security policies read."""
        return {
            "app.ontology_tenant": self.tenant_id,
            "app.ontology_domains": ",".join(self.domains),
            "app.ontology_ver": self.ontology_ver,
            "app.ontology_acl_tags": ",".join(self.acl_tags),
        }


class TermSummary(BaseModel):
    """One concept as the workbench and the Agent both see it (post-merge)."""

    model_config = ConfigDict(extra="allow", frozen=True)

    id: str
    name: str
    domain: str
    kind: EntityKind
    description: str | None = None
    aliases: list[str] = Field(default_factory=list)
    track: Track
    score: float | None = None


class RelationEdge(BaseModel):
    model_config = ConfigDict(extra="allow", frozen=True)

    id: str
    source_id: str
    target_id: str
    type: RelationType
    label: str
    track: Track


class Detail(BaseModel):
    """Mapping / Constraint / Evidence payload; common keys stay stable, extras may grow."""

    model_config = ConfigDict(extra="allow", frozen=True)

    id: str
    target_ids: list[str] = Field(default_factory=list)
    title: str
    description: str | None = None
    track: Track | None = None
    source_uri: str | None = None


class OntologyEnvelope(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    version: str
    slice: dict[str, str]


class ManifestResult(OntologyEnvelope):
    domains: list[dict[str, str]]
    kinds: list[dict[str, str]]
    featured: list[TermSummary]
    counts: dict[str, int] = Field(default_factory=dict)
    protocol: dict[str, JsonValue] = Field(default_factory=dict)


class BrowseResult(OntologyEnvelope):
    results: list[TermSummary]
    query: str
    applied_filters: dict[str, JsonValue] = Field(default_factory=dict)
    matched: int = 0
    truncated: bool = False


class ResolveResult(OntologyEnvelope):
    terms: list[TermSummary]
    relations: list[RelationEdge]
    mappings: list[Detail]
    constraints: list[Detail]
    evidence: list[Detail]
    requested: dict[str, JsonValue] = Field(default_factory=dict)
    telemetry: dict[str, JsonValue] = Field(default_factory=dict)


MAX_CONCEPTS = 24
MAX_DEPTH = 3


class ResolveRequest(BaseModel):
    """Request body of ``POST /api/ontology/resolve``.

    ``extra="forbid"`` is part of the security contract: a caller cannot smuggle
    an identity, tenant or domain field past the interface.
    """

    model_config = ConfigDict(extra="forbid")

    concept_ids: list[str] = Field(min_length=1, max_length=MAX_CONCEPTS)
    depth: int = Field(default=1, ge=1, le=MAX_DEPTH)
    as_of: str | None = None
    known_at: str | None = None
    include_mappings: bool = True
    include_constraints: bool = True
    include_evidence: bool = False


def parse_instant(value: str | None, *, name: str, fallback: datetime) -> datetime:
    """Parse one ISO-8601 slice bound, rejecting anything unbounded or malformed."""
    if value is None or not value.strip():
        return fallback
    text = value.strip().replace("Z", "+00:00")
    try:
        moment = datetime.fromisoformat(text)
    except ValueError as error:
        raise InvalidFilter(f"{name} 必须是 ISO-8601 时刻：{value!r}") from error
    if moment.tzinfo is None:
        raise InvalidFilter(f"{name} 必须带时区偏移，例如 {value}T00:00:00+00:00")
    if moment.year < 1970 or moment.year > 2100:
        raise InvalidFilter(f"{name} 超出 Demo 允许的时态范围：{_iso(moment)}")
    return moment.astimezone(timezone.utc)


def parse_bool(value: str | None, *, name: str, default: bool) -> bool:
    if value is None or not value.strip():
        return default
    text = value.strip().lower()
    if text in {"1", "true", "yes", "on"}:
        return True
    if text in {"0", "false", "no", "off"}:
        return False
    raise InvalidFilter(f"{name} 只接受布尔值，收到 {value!r}")


def bounded_int(value: str | int | None, *, name: str, default: int, low: int, high: int) -> int:
    try:
        number = int(default if value is None or value == "" else int(str(value)))
    except ValueError as error:
        raise InvalidFilter(f"{name} 必须是整数，收到 {value!r}") from error
    if not low <= number <= high:
        raise InvalidFilter(f"{name} 需在 {low}–{high} 之间，收到 {number}")
    return number


def merge_alias_lists(primary: Sequence[str], extra: Sequence[str]) -> tuple[list[str], list[str]]:
    """Safe union of adaptive aliases onto the authoritative list.

    Returns the merged list plus the additions actually taken, so the caller can
    label provenance without re-deriving it.
    """
    seen = {alias for alias in primary}
    merged = list(primary)
    added: list[str] = []
    for alias in extra:
        if alias and alias not in seen:
            seen.add(alias)
            merged.append(alias)
            added.append(alias)
    return merged, added
