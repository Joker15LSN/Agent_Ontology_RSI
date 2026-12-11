"""Ontology read interface on the DB-free twin: merge, budget, authority, status codes.

These guard the shared rules that both adapters import (``reader.py``), the
server-side scope construction (``scope.py``) and the HTTP status mapping
(``http.py``) without needing PostgreSQL.  The database-backed half of the same
claims runs through ``ontology-rsi ontology-verify``.
"""

from __future__ import annotations

import copy
import dataclasses
import json
import unittest
from typing import Any

from fastapi import FastAPI
from fastapi.testclient import TestClient

from agent_ontology_rsi.identity import authenticate, mint
from agent_ontology_rsi.ontology import http as ontology_http
from agent_ontology_rsi.ontology.contracts import (
    TOKEN_CEILINGS,
    InvalidFilter,
    ResolveRequest,
    ScopeForbidden,
    TargetUnavailable,
    count_tokens,
)
from agent_ontology_rsi.ontology.reader import SeedOntology, fuse_rrf, merge_concepts, rank_order
from agent_ontology_rsi.ontology.scope import Release, scope_for
from agent_ontology_rsi.ontology.seed import expand, load_ontology_document
from agent_ontology_rsi.runtime import Settings

SLICE = {"as_of": "2026-12-01T00:00:00+00:00", "known_at": "2026-12-01T00:00:00+00:00"}
FOCUS = "term:metric:contract_completion_rate"


def seed_reader() -> SeedOntology:
    settings = Settings.from_env()
    return SeedOntology(expand(load_ontology_document(settings.ontology_seed_file)))


class _Fixture(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.settings = dataclasses.replace(Settings.from_env(), ontology_database_url="")
        cls.reader = seed_reader()
        cls.release = cls.reader.release

    def scope(self, role: str, **bounds: str):
        token = mint(self.settings, role)
        identity = authenticate(self.settings, f"Bearer {token}")
        assert identity is not None
        return scope_for(self.settings, identity, release=self.release, **(bounds or SLICE))


class SeedAssetTest(_Fixture):
    def test_expansion_is_deterministic(self) -> None:
        first = seed_reader().rows
        second = seed_reader().rows
        self.assertEqual(first.counts(), second.counts())
        self.assertEqual(
            [json.dumps(row, sort_keys=True, default=str) for row in first.terms],
            [json.dumps(row, sort_keys=True, default=str) for row in second.terms],
            "the versioned seed must expand to the exact same rows every run",
        )

    def test_metric_without_binding_is_rejected(self) -> None:
        document = load_ontology_document(self.settings.ontology_seed_file)
        metric = next(row for row in document["terms"] if row["entity_kind"] == "business_metric")
        document = copy.deepcopy(document)
        document["mappings"] = [m for m in document["mappings"] if m["term_id"] != metric["term_id"]]
        with self.assertRaises(ValueError):
            expand(document)


class MergeRuleTest(_Fixture):
    def test_authoritative_dominance_and_alias_safe_union(self) -> None:
        merged = merge_concepts(
            [
                {
                    "term_id": "term:x", "track": "authoritative", "name": "权威名", "business_domain": "operation_360",
                    "entity_kind": "business_metric", "description": "权威口径", "aliases": ["别名一"],
                    "governance_tier": "L3_AUTHORITATIVE", "owner_role": "data_owner",
                },
                {
                    "term_id": "term:x", "track": "adaptive", "name": "自适应名", "business_domain": "operation_360",
                    "entity_kind": "business_metric", "description": "自适应口径", "aliases": ["别名一", "受治理别名"],
                    "governance_tier": "L1_ADAPTIVE", "owner_role": "agent",
                },
            ]
        )["term:x"]
        self.assertEqual(merged.name, "权威名")
        self.assertEqual(merged.track, "authoritative")
        self.assertEqual(merged.aliases, ["别名一", "受治理别名"])
        self.assertEqual(merged.added_aliases, ["受治理别名"])
        self.assertEqual(merged.provenance, "authoritative+adaptive_verified")

    def test_rrf_weighting_and_tie_break(self) -> None:
        fused = fuse_rrf([("exact", ["term:b", "term:a"]), ("vector", ["term:a", "term:b"])])
        ordered = rank_order(fused)
        self.assertEqual(sorted(ordered), ["term:a", "term:b"])
        tie = fuse_rrf([("exact", ["term:b"]), ("exact", ["term:a"])])
        self.assertEqual(rank_order(tie), ["term:a", "term:b"], "ties must break by term id, not row order")


class ReadInterfaceTest(_Fixture):
    def test_manifest_bounded_and_catalog_scoped(self) -> None:
        for role in ("operator", "domain_analyst"):
            result = self.reader.manifest(self.scope(role))
            body = result.model_dump(mode="json")
            self.assertLessEqual(count_tokens(body), TOKEN_CEILINGS["manifest"], role)
            granted = {"operator": {"operation_360"}, "domain_analyst": {"operation_360", "hr_360"}}[role]
            self.assertEqual({d["id"] for d in result.domains}, granted)

    def test_browse_requires_query_and_respects_domain_grant(self) -> None:
        with self.assertRaises(InvalidFilter):
            self.reader.browse(self.scope("operator"), query="  ", limit=5, domain=None, kind=None)
        with self.assertRaises(InvalidFilter):
            self.reader.browse(self.scope("operator"), query="合同", limit=5, domain="hr_360", kind=None)
        result = self.reader.browse(self.scope("domain_analyst"), query="人力成本", limit=10, domain=None, kind=None)
        self.assertTrue(result.results)
        self.assertTrue(all(item.domain == "hr_360" or item.score is not None for item in result.results))

    def test_resolve_unknown_concept_is_404(self) -> None:
        with self.assertRaises(TargetUnavailable):
            self.reader.resolve(self.scope("operator"), ResolveRequest(concept_ids=["term:no:such"]))

    def test_traversal_depth_and_invisible_endpoints(self) -> None:
        from pydantic import ValidationError

        with self.assertRaises(ValidationError):
            ResolveRequest(concept_ids=[FOCUS], depth=99)
        scope = self.scope("operator")
        deep = self.reader.resolve(scope, ResolveRequest(concept_ids=[FOCUS], depth=3))
        self.assertEqual(deep.telemetry["depth_applied"], 3)
        visible_ids = {item.id for item in deep.terms}
        dropped = deep.telemetry["dropped_edges"]
        # 授权只覆盖 operation_360：跨到 hr_360 / marketing_360 的边必须被拦，且隐藏端点不得外泄。
        self.assertTrue(any(item["reason"] == "endpoint_not_visible" for item in dropped))
        for item in dropped:
            self.assertNotIn(item["relation_id"], {edge.id for edge in deep.relations})
        for edge in deep.relations:
            self.assertIn(edge.source_id, visible_ids)
            self.assertIn(edge.target_id, visible_ids)

    def test_slices_change_the_answer(self) -> None:
        early = self.reader.resolve(self.scope("operator", as_of="2026-01-15T00:00:00+00:00", known_at="2026-01-15T00:00:00+00:00"), ResolveRequest(concept_ids=[FOCUS], depth=1, include_evidence=True))
        current = self.reader.resolve(self.scope("operator", **SLICE), ResolveRequest(concept_ids=[FOCUS], depth=1, include_evidence=True))
        self.assertNotEqual(
            sorted(c.title for c in early.constraints),
            sorted(c.title for c in current.constraints),
            "the documented slices must disagree on the caliber rules",
        )
        self.assertGreater(len(current.telemetry["conflicts"]), len(early.telemetry["conflicts"]))

    def test_tenant_isolation_on_shared_term_ids(self) -> None:
        acme = self.reader.resolve(self.scope("operator"), ResolveRequest(concept_ids=["term:metric:contract_amount"], depth=1))
        north = self.reader.resolve(self.scope("tenant_b_operator"), ResolveRequest(concept_ids=["term:metric:contract_amount"], depth=1))
        self.assertTrue(acme.terms and north.terms)
        self.assertNotEqual(
            {e.id for e in acme.relations},
            {e.id for e in north.relations},
            "the same term id must resolve to the caller's own tenant subgraph only",
        )


class ScopeAuthorityTest(_Fixture):
    def test_ungranted_role_has_no_ontology_read(self) -> None:
        from agent_ontology_rsi.ontology.scope import grant_for
        from agent_ontology_rsi.identity import EVOLUTION

        with self.assertRaises(ScopeForbidden):
            grant_for(EVOLUTION)

    def test_slice_bounds_are_validated(self) -> None:
        for bad in ("2026-01-01", "nonsense", "2200-01-01T00:00:00+00:00"):
            with self.assertRaises(InvalidFilter, msg=bad):
                self.scope("operator", as_of=bad)


class HttpFaceTest(_Fixture):
    @classmethod
    def setUpClass(cls) -> None:
        super().setUpClass()
        app = FastAPI()
        app.include_router(ontology_http.router)
        app.state.settings = cls.settings
        app.state.ontology = cls.reader
        cls.client = TestClient(app)

    def _header(self, role: str) -> dict[str, str]:
        return {"Authorization": f"Bearer {mint(self.settings, role)}"}

    def test_missing_and_invalid_credentials_are_401(self) -> None:
        self.assertEqual(self.client.get("/api/ontology/manifest").status_code, 401)
        self.assertEqual(
            self.client.get("/api/ontology/manifest", headers={"Authorization": "Bearer junk"}).status_code,
            401,
        )

    def test_ungranted_role_is_403(self) -> None:
        response = self.client.get("/api/ontology/manifest", headers=self._header("evaluator"))
        self.assertEqual(response.status_code, 403)

    def test_invalid_filters_are_422(self) -> None:
        headers = self._header("operator")
        self.assertEqual(self.client.get("/api/ontology/browse", headers=headers, params={"q": "合同", "limit": "abc"}).status_code, 422)
        self.assertEqual(self.client.get("/api/ontology/manifest", headers=headers, params={"as_of": "yesterday"}).status_code, 422)

    def test_unreadable_targets_are_404(self) -> None:
        response = self.client.post(
            "/api/ontology/resolve",
            headers=self._header("operator"),
            json={"concept_ids": ["term:hr:secret_unreadable"]},
        )
        self.assertEqual(response.status_code, 404)

    def test_body_cannot_smuggle_identity_fields(self) -> None:
        response = self.client.post(
            "/api/ontology/resolve",
            headers=self._header("operator"),
            json={"concept_ids": [FOCUS], "tenant_id": "T_NORTH", "role": "domain_analyst"},
        )
        self.assertEqual(response.status_code, 422)

    def test_manifest_reports_token_budget_in_headers(self) -> None:
        response = self.client.get("/api/ontology/manifest", headers=self._header("operator"))
        self.assertEqual(response.status_code, 200)
        self.assertLessEqual(int(response.headers["X-Demo-Ontology-Tokens"]), TOKEN_CEILINGS["manifest"])
        self.assertEqual(response.headers["X-Demo-Ontology-Estimator"], "demo-tokens-v1")
        self.assertEqual(int(response.headers["X-Demo-Ontology-Ceiling"]), TOKEN_CEILINGS["manifest"])


if __name__ == "__main__":
    unittest.main()
