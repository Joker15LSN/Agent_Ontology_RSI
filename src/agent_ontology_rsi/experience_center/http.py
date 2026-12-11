"""The ``/api/experience`` browse face: read-only, server-authorized, trimmed per caller.

Two routes, and both do the same four things in the same order — verify the bearer token, ask
:func:`~agent_ontology_rsi.experience_center.grants.scope_for` what experience that identity may
browse, project the stored entry onto what it may see, translate a failure into a status.  The
page sends ``stage`` and ``limit`` and nothing else: tenant, identity, department and personal
ownership all come from the verified token, so no query parameter can widen a browse.

Every response body is re-validated through the contract models before it leaves, which is why
a summary can never grow a field the frontend was not told about: :class:`ExperienceSummary`
forbids extras, so drift raises here instead of shipping an undocumented shape.
"""

from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Iterator

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse

from ..identity import authenticate
from ..runtime import Settings
from .contracts import (
    DEFAULT_LIMIT,
    MAX_LIMIT,
    STAGES,
    ExperienceDetail,
    ExperienceSummary,
    InvalidFilter,
    OntologyFailure,
    ScopeForbidden,
    TargetUnavailable,
    bounded_int,
    entry_from,
)
from .grants import ExperienceGrant, scope_for
from .repository import make_store


@contextmanager
def failures() -> Iterator[None]:
    """One place where a funnel failure becomes an HTTP status: 403 / 404 / 422 / 500."""
    try:
        yield
    except OntologyFailure as error:
        raise HTTPException(status_code=error.status, detail=error.detail) from error


def make_repository(settings: Settings) -> Any:
    """Composition root for the read face: the page identity, which cannot write."""
    return make_store(settings)


def repository_for(request: Request) -> Any:
    store = getattr(request.app.state, "experience", None)
    if store is None:
        store = make_repository(request.app.state.settings)
        request.app.state.experience = store
    return store


def grant_for(request: Request) -> ExperienceGrant:
    """Identity in, experience authority out; an unverifiable token stops here with 401.

    The role table is consulted *before* any entry is read, so a role without experience scope
    never reaches a query — and never learns whether the resource it asked for exists.
    """
    settings: Settings = request.app.state.settings
    identity = authenticate(settings, request.headers.get("Authorization"))
    if identity is None:
        raise HTTPException(status_code=401, detail="需要有效的 Demo Bearer 凭证")
    with failures():
        return scope_for(settings, identity)


def _stage_filter(stage: str | None) -> str | None:
    if stage in (None, ""):
        return None
    if stage not in STAGES:
        raise InvalidFilter(f"stage 需为 {'/'.join(STAGES)} 之一，收到 {stage!r}")
    return stage


def readable_entries(request: Request, grant: ExperienceGrant) -> list[Any]:
    """Every published entry this identity may read, in one filtering path.

    An identity that ends up with nothing — a role without experience scope was already refused
    by :func:`scope_for`, so in practice this is a cross-tenant caller — answers 403 rather than
    an empty 200: "no experience for this identity" is an authorization fact about the caller,
    not a search that happened to miss.
    """
    rows = [entry for entry in repository_for(request).entries() if grant.reads(entry)]
    if not rows:
        raise ScopeForbidden(f"身份 {grant.subject} 在当前租户下没有可浏览的经验条目")
    return rows


router = APIRouter(prefix="/api/experience", tags=["experience"])


@router.get("")
def browse(request: Request, stage: str | None = None, limit: str | int | None = None) -> JSONResponse:
    """The authorized slice of the funnel: summaries only, newest first."""
    grant = grant_for(request)
    with failures():
        wanted = _stage_filter(stage)
        size = bounded_int(limit, name="limit", default=DEFAULT_LIMIT, low=1, high=MAX_LIMIT)
        rows = [
            ExperienceSummary.model_validate(entry_from(entry, detail=False, trace_ids=False))
            for entry in readable_entries(request, grant)
            if wanted is None or entry.stage == wanted
        ][:size]
    return JSONResponse(
        status_code=200,
        content={
            "entries": [row.model_dump() for row in rows],
            "stage": wanted or "all",
            "limit": size,
            "available_stages": list(STAGES),
        },
    )


@router.get("/{entry_id}")
def detail(entry_id: str, request: Request) -> JSONResponse:
    """One entry in full, with the replay handle released only inside the caller's boundary.

    A missing row and a row outside this grant answer identically: 404 without saying which, so
    browsing cannot be used to probe which experience another department recorded.
    """
    grant = grant_for(request)
    with failures():
        entry = next((item for item in readable_entries(request, grant) if item.id == entry_id), None)
        if entry is None:
            raise TargetUnavailable(f"经验条目 {entry_id} 不存在或不在你的作用域内")
        body = ExperienceDetail.model_validate(
            entry_from(entry, detail=True, trace_ids=grant.replays(entry))
        )
    return JSONResponse(status_code=200, content=body.model_dump())


__all__ = [
    "browse",
    "failures",
    "readable_entries",
    "detail",
    "grant_for",
    "make_repository",
    "repository_for",
    "router",
]
