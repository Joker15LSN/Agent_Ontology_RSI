"""The ``/api/ontology/*`` face of the read interface — thin by design.

Every route here does exactly four things: verify the bearer token, ask
:func:`~agent_ontology_rsi.ontology.scope.scope_for` what authority that identity has
over the requested slice, call one of the three reader methods, and translate a
:class:`~agent_ontology_rsi.ontology.contracts.OntologyFailure` into an HTTP status.
No route reads a tenant, a domain grant or a version from the request, and no read rule
lives here — that is what makes the HTTP face and the MCP face of this interface
incapable of drifting apart.
"""

from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Iterator

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse

from ..identity import authenticate
from ..runtime import Settings
from .contracts import (
    BrowseResult,
    ManifestResult,
    OntologyFailure,
    ResolveRequest,
    ResolveResult,
    Scope,
    bounded_int,
    count_tokens,
    TOKEN_CEILINGS,
)
from .postgres import OntologyPool, PostgresOntology
from .reader import OntologyReader, SeedOntology
from .scope import scope_for
from .seed import expand, load_ontology_document

DEFAULT_BROWSE_LIMIT = 10
MAX_BROWSE_LIMIT = 50


def make_reader(settings: Settings) -> OntologyReader:
    """Composition root for both consumers: PostgreSQL when a reader DSN is configured."""
    if settings.ontology_database_url:
        return PostgresOntology(OntologyPool(settings.ontology_database_url))
    return SeedOntology(expand(load_ontology_document(settings.ontology_seed_file)))


@contextmanager
def failures() -> Iterator[None]:
    """One place where a read failure becomes an HTTP status: 403 / 404 / 422 / 500."""
    try:
        yield
    except OntologyFailure as error:
        raise HTTPException(status_code=error.status, detail=error.detail) from error


def reader_for(request: Request) -> OntologyReader:
    reader = getattr(request.app.state, "ontology", None)
    if reader is None:
        reader = make_reader(request.app.state.settings)
        request.app.state.ontology = reader
    return reader


def ontology_scope(request: Request, *, as_of: str | None, known_at: str | None) -> Scope:
    """Identity in, authority out — the only path a slice bound takes.

    The token is verified before anything is read, so ``scope.subject`` and
    ``scope.role`` cannot be claimed by a body field, and an ungranted role stops here
    with 403 rather than reaching a query.
    """
    settings: Settings = request.app.state.settings
    identity = authenticate(settings, request.headers.get("Authorization"))
    if identity is None:
        raise HTTPException(status_code=401, detail="需要有效的 Demo Bearer 凭证")
    with failures():
        return scope_for(
            settings,
            identity,
            release=reader_for(request).release,
            as_of=as_of,
            known_at=known_at,
        )


router = APIRouter(prefix="/api/ontology", tags=["ontology"])


@router.get("/manifest")
def manifest(request: Request, as_of: str | None = None, known_at: str | None = None) -> JSONResponse:
    """The slice index: which domains this identity owns, which kinds exist, what is featured."""
    scope = ontology_scope(request, as_of=as_of, known_at=known_at)
    with failures():
        result: ManifestResult = reader_for(request).manifest(scope)
    return _payload(result)


@router.get("/browse")
def browse(
    request: Request,
    q: str = "",
    limit: str | int | None = None,
    domain: str | None = None,
    kind: str | None = None,
    as_of: str | None = None,
    known_at: str | None = None,
) -> JSONResponse:
    """Hybrid retrieval over the authorized slice; ordering is the server's, never the page's."""
    scope = ontology_scope(request, as_of=as_of, known_at=known_at)
    with failures():
        # ``bounded_int`` also answers 422 for a malformed limit, so it belongs inside
        # the failure translation instead of escaping as a 500.
        size = bounded_int(limit, name="limit", default=DEFAULT_BROWSE_LIMIT, low=1, high=MAX_BROWSE_LIMIT)
        result: BrowseResult = reader_for(request).browse(
            scope,
            query=q,
            limit=size,
            domain=domain,
            kind=kind,
        )
    return _payload(result)


@router.post("/resolve")
def resolve(request: Request, payload: ResolveRequest) -> JSONResponse:
    """Concept detail plus the depth-bounded neighborhood, under the same authorized slice.

    ``ResolveRequest`` forbids unknown fields, so an identity, tenant or version cannot
    be smuggled in through the body; ``concept_ids`` is capped at
    :data:`~agent_ontology_rsi.ontology.contracts.MAX_CONCEPTS` before any query runs.
    """
    scope = ontology_scope(request, as_of=payload.as_of, known_at=payload.known_at)
    with failures():
        result: ResolveResult = reader_for(request).resolve(scope, payload)
    return _payload(result)


def _payload(model: Any) -> JSONResponse:
    """Serialize a result unchanged, and report the measurement in headers instead.

    The body stays exactly the contract shape, so a page or an Agent parses the same keys
    it documents; the token count rides along as metadata the budget is auditable against.
    """
    body = model.model_dump(mode="json")
    return JSONResponse(
        content=body,
        headers={
            "X-Demo-Ontology-Tokens": str(count_tokens(body)),
            "X-Demo-Ontology-Ceiling": str(_ceiling_for(model)),
            "X-Demo-Ontology-Estimator": "demo-tokens-v1",
        },
    )


def _ceiling_for(model: Any) -> int:
    if isinstance(model, ManifestResult):
        return TOKEN_CEILINGS["manifest"]
    if isinstance(model, BrowseResult):
        return TOKEN_CEILINGS["browse"]
    return TOKEN_CEILINGS["resolve"]


__all__ = ["make_reader", "ontology_scope", "reader_for", "router"]
