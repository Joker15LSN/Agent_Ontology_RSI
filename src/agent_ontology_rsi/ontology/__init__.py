"""The enterprise ontology read layer: one interface, two adapters, two transports.

``contracts`` declares what a caller must know, ``scope`` turns a verified identity
into read authority, ``seed`` owns the versioned asset, ``reader`` holds the read
rules and the in-memory adapter, ``postgres`` the PostgreSQL 17 adapter behind
row-level security, and ``mcp`` the FastMCP surface over the same three reads.
"""

from __future__ import annotations

from .contracts import (
    MAX_CONCEPTS,
    MAX_DEPTH,
    TOKEN_CEILINGS,
    BrowseResult,
    Detail,
    InvalidFilter,
    ManifestResult,
    OntologyEnvelope,
    OntologyFailure,
    RelationEdge,
    ResolveRequest,
    ResolveResult,
    Scope,
    ScopeForbidden,
    Slice,
    TargetUnavailable,
    TermSummary,
    count_tokens,
)
from .reader import MergedTerm, OntologyReader, SeedOntology
from .scope import DOMAIN_ANALYST, NORTH, OPERATOR, TENANT_B_OPERATOR, Release, ROLE_GRANTS, scope_for
from .seed import ONTOLOGY_SEED_VERSION, OntologyRows, expand, load_ontology_document

__all__ = [
    "BrowseResult",
    "Detail",
    "DOMAIN_ANALYST",
    "InvalidFilter",
    "MAX_CONCEPTS",
    "MAX_DEPTH",
    "MergedTerm",
    "NORTH",
    "ONTOLOGY_SEED_VERSION",
    "OPERATOR",
    "OntologyEnvelope",
    "OntologyFailure",
    "OntologyReader",
    "OntologyRows",
    "Release",
    "RelationEdge",
    "ResolveRequest",
    "ResolveResult",
    "ROLE_GRANTS",
    "Scope",
    "ScopeForbidden",
    "SeedOntology",
    "Slice",
    "TargetUnavailable",
    "TermSummary",
    "TOKEN_CEILINGS",
    "TENANT_B_OPERATOR",
    "count_tokens",
    "expand",
    "load_ontology_document",
    "scope_for",
]
