"""Experience-plane regressions: the funnel gates, the authorization matrix, the HTTP contract.

Three seams are covered deliberately separately, because the task's safety claims live in
different places:

* the **funnel** (:mod:`agent_ontology_rsi.experience_center.funnel`) is proven on synthetic
  rows, so a gate can be pinned without waiting for the Demo seed to happen to produce four
  independent questions;
* the **grant** (``grants.scope_for`` + ``ExperienceGrant``) is proven directly from the
  versioned role table, which is the only place scope may come from;
* the **HTTP face** is proven through the same ``TestClient`` shape the ontology read tests use.

Everything runs against :class:`JsonlExperienceStore` in a temp directory: the Postgres path is
the same code with a different adapter, and migration ``0009`` is what pins the read-only
identity at the database layer.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import tempfile
import unittest
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from agent_ontology_rsi.api import app
from agent_ontology_rsi.experience import REDACTION_VERSION
from agent_ontology_rsi.experience_center import verify as plane
from agent_ontology_rsi.experience_center.contracts import (
    Entry,
    Evidence,
    count_tokens,
    entry_from,
)
from agent_ontology_rsi.experience_center.funnel import ExperienceFunnel, Policy
from agent_ontology_rsi.experience_center.grants import (
    UNKNOWN_ORIGIN,
    ExperienceGrant,
    honoured_trace_visibility,
    scope_for,
    shipped_scopes,
)
from agent_ontology_rsi.experience_center.repository import (
    ExperienceStoreUnavailable,
    JsonlExperienceStore,
    decode,
    encode,
)
from agent_ontology_rsi.identity import DEMO_IDENTITIES, Identity, mint
from agent_ontology_rsi.harness import RunHarness
from agent_ontology_rsi.runtime import Settings
from agent_ontology_rsi.store import TRACE_PROVENANCE_COLUMNS as PROVENANCE_KEYS, build_store
from agent_ontology_rsi.telemetry import Observability

DEPARTMENT = "经营分析中心"


def trace(
    trace_id: str,
    question_id: str,
    *,
    status: str = "succeeded",
    answer: str = "华东区域 2026 年合同额为 2450.00 万元，共 3 份合同。",
    duration_ms: int = 900,
    created_at: str = "2026-12-06T00:00:00Z",
    tenant: str = "T_ACME",
    visibility: str = "public",
    owner_subject: str = "demo-operator",
    owner_department: str = "华东销售部",
    effective_domains: tuple[str, ...] = (),
) -> dict[str, Any]:
    """A trajectory row shaped like ``store.recent_traces`` output, provenance included.

    An empty ``effective_domains`` is the legacy shape: the row predates migration ``0010``, so
    the funnel has nothing more trustworthy than the question's declared domains to work from.
    """
    return {
        "trace_id": trace_id,
        "question_id": question_id,
        "created_at": created_at,
        "prompt": f"{question_id} 的取数请求",
        "answer": answer,
        "status": status,
        "duration_ms": duration_ms,
        "demo_version": "demo-v5",
        "tenant": tenant,
        "visibility": visibility,
        "owner_subject": owner_subject,
        "owner_department": owner_department,
        "effective_domains": list(effective_domains),
        "envelope": {"enterprise.release_bundle_id": "R_iter5"},
        "events": [
            {"seq": 1, "name": "tool_call", "payload": {"tool": "query_contract_metric", "args": {"employee_no": "EMP0001"}}},
            {"seq": 2, "name": "tool_result", "payload": {"email": "zhangsan@example.com", "value": 2450.0}},
        ],
    }


def funnel(policy_overrides: dict[str, Any] | None = None) -> ExperienceFunnel:
    """A funnel over a synthetic seed: real gates, fixed inputs, no dependence on the Demo卷.

    The shipped seed is exercised by ``plane.build``/``plane.verify`` and the HTTP class below;
    keeping the unit gates on synthetic rows is what lets each gate be isolated (three independent
    questions *and* a failed cluster, for instance) without editing versioned data.
    """
    settings = dataclasses.replace(Settings.from_env(), store_backend="memory")
    seed: dict[str, Any] = {
        "experience_seed_version": "exp-v1",
        "tenant": "T_ACME",
        "policy": {"promotion": {"domain_skill": {}, "policy": {}}},
        "domain_departments": {"hr_org": DEPARTMENT, "contract_ops": "华东销售部"},
        "question_scopes": {
            "q_a": "public",
            "q_b": "public",
            "q_c": "public",
            "q_hr": "department",
            "q_personal": "personal",
        },
        "question_domains": {
            "q_a": ["contract_ops"],
            "q_b": ["contract_ops"],
            "q_c": ["contract_ops"],
            "q_hr": ["contract_ops", "hr_org"],
        },
        "entries": [],
        "promotion_candidates": [],
    }
    if policy_overrides:
        seed["policy"].update(policy_overrides)
    return ExperienceFunnel(settings, seed=seed)


class EpisodeStageTest(unittest.TestCase):
    def test_episode_is_derived_per_declared_question_and_stays_in_token_budget(self) -> None:
        produced, held = funnel().episodes(
            [
                trace("a" * 32, "q_a"),
                trace("b" * 32, "q_hr", answer="在" * 4000),
            ]
        )
        self.assertEqual([entry.id for entry in produced], ["exp-episode-" + "a" * 12, "exp-episode-" + "b" * 12])
        self.assertEqual(held, [])
        for entry in produced:
            self.assertLessEqual(count_tokens(f"{entry.title}\n{entry.summary}"), 600)
            self.assertTrue(entry.evidence[0].trace_id, "the replay handle is stored, then trimmed per read")

    def test_personal_and_undeclared_questions_are_held_out(self) -> None:
        produced, held = funnel().episodes(
            [
                trace("c" * 32, "q_personal"),
                trace("d" * 32, "q_not_in_seed"),
                trace("", "q_a"),
            ]
        )
        self.assertEqual(produced, [])
        self.assertEqual(len(held), 3)
        self.assertIn("个人作用域", held[0]["reason"])
        self.assertIn("未在版本化种子中声明", held[1]["reason"])

    def test_department_episode_carries_the_seeds_department_not_an_inferred_one(self) -> None:
        produced, _ = funnel().episodes([trace("e" * 32, "q_hr")])
        entry = produced[0]
        self.assertEqual(entry.scope, "department")
        self.assertEqual(entry.tenant, "T_ACME")
        self.assertEqual(
            entry.department,
            "华东销售部",
            "the department comes from the seed's domain map (first declared domain), never from the trace",
        )
        self.assertNotEqual(entry.department, DEPARTMENT)

    def test_run_from_another_tenant_never_enters_this_tenants_experience(self) -> None:
        # 另一租户跑同一道题（哪怕被拒）也不能被按题目归并成本租户的公共经验：隔离看的是
        # 入库时盖上的租户章，不是题面声明。
        produced, held = funnel().episodes(
            [
                trace("f" * 32, "q_a", tenant="T_BRIDGE", owner_subject="bridge-operator",
                      owner_department="北辰集团运营组", effective_domains=()),
                trace("1" * 32, "q_a"),
            ]
        )
        self.assertEqual([entry.id for entry in produced], ["exp-episode-" + "1" * 12])
        self.assertEqual(len(held), 1)
        self.assertIn("T_BRIDGE", held[0]["reason"])
        self.assertIn("按租户隔离", held[0]["reason"])

    def test_episode_domains_are_narrowed_to_the_authority_the_run_actually_held(self) -> None:
        # 题面声明两个域，但这次运行只被授权 contract_ops：越权域不写进 episode，也不参与聚类。
        produced, _ = funnel().episodes(
            [trace("2" * 32, "q_hr", visibility="department", owner_department=DEPARTMENT,
                   effective_domains=("contract_ops",))]
        )
        entry = produced[0]
        self.assertEqual(entry.domains, ("contract_ops",))
        self.assertEqual(entry.scope, "department")
        self.assertEqual(entry.tenant, "T_ACME")

    def test_trace_visibility_only_tightens_the_declared_scope(self) -> None:
        produced, _ = funnel().episodes([trace("3" * 32, "q_a", visibility="department")])
        self.assertEqual(produced[0].scope, "department", "public 题目上盖了 department 章时按更严的发布")
        produced, _ = funnel().episodes([trace("4" * 32, "q_hr", visibility="public")])
        self.assertEqual(produced[0].scope, "department", "种子声明的 department 不会被默认可见性放宽")

    def test_a_row_without_a_server_stamp_is_held_out_of_public_experience(self) -> None:
        """迁移 0010 之前写入的迭代 5 轨迹不再被发布成本租户的公开经验。

        六列全空加一个 public 默认章只能证明"当时没盖过章"：它既不能证明这次运行只读了公开域，
        也不能证明它是发布租户跑的。数据仍留在库里，但漏斗停止复用它；同一行一旦带上可信来源章就
        照常发布，说明门槛是"有没有来源"，而不是"公开还是受限"。
        """
        row = trace("5" * 32, "q_a")
        for key in ("tenant", "visibility", "owner_subject", "owner_department", "effective_domains"):
            row.pop(key)
        produced, held = funnel().episodes([row])
        self.assertEqual(produced, [], "未知来源不得自动并入本租户经验")
        self.assertEqual([item["trace_id"] for item in held], ["5" * 32])
        self.assertIn("缺少服务端来源章", held[0]["reason"])
        produced, held = funnel().episodes([trace("6" * 32, "q_a")])
        self.assertEqual([entry.id for entry in produced], ["exp-episode-" + "6" * 12])
        self.assertEqual(held, [], "带可信来源章的公开题目照常发布")
        self.assertEqual(produced[0].tenant, "T_ACME")

    def test_text_is_scrubbed_on_the_way_in_and_the_rules_are_recorded(self) -> None:
        produced, _ = funnel().episodes([trace("f" * 32, "q_a")])
        entry = produced[0]
        body = f"{entry.title}\n{entry.summary}\n{encode(entry)}"
        for needle in ("2450.00", "EMP0001", "zhangsan@example.com"):
            self.assertNotIn(needle, body)
        self.assertEqual(entry.metrics["desensitization_version"], REDACTION_VERSION)
        self.assertIn("amount", entry.metrics["redacted_kinds"])


class PatternStageTest(unittest.TestCase):
    def test_pattern_needs_independent_questions_not_reruns(self) -> None:
        episodes, _ = funnel().episodes([trace(f"{index:032d}", "q_a") for index in range(4)])
        produced, held = funnel().patterns(episodes)
        self.assertEqual(produced, [])
        self.assertEqual(held[0]["questions"], ["q_a"])
        self.assertIn("未达晋升 pattern 所需的 3 道", held[0]["reason"])

    def test_three_distinct_questions_form_one_pattern_whose_scope_is_the_narrowest(self) -> None:
        episodes, _ = funnel().episodes(
            [
                trace("0" * 32, "q_a"),
                trace("1" * 32, "q_b"),
                trace("2" * 32, "q_c"),
                trace("3" * 32, "q_hr"),
            ]
        )
        produced, held = funnel().patterns(episodes)
        cluster = next(entry for entry in produced if entry.domains == ("contract_ops",))
        self.assertEqual(cluster.metrics["questions"], 4)
        self.assertEqual(sorted(cluster.metrics["question_ids"]), ["q_a", "q_b", "q_c", "q_hr"])
        self.assertEqual(cluster.metrics["runs"], 4)
        self.assertEqual(cluster.scope, "department", "one department member narrows the whole cluster")
        self.assertEqual(
            sorted(item.trace_id for item in cluster.evidence if item.trace_id),
            ["3" * 32],
            "卡片给出的句柄必须落在卡片自己的边界内：比聚类更松的成员只留标签，"
            "否则一张 department 卡会指向一条谁都能回放的轨迹",
        )
        self.assertEqual([entry["domain"] for entry in held], ["hr_org"])

    def test_all_failed_cluster_never_becomes_a_positive_pattern(self) -> None:
        episodes, _ = funnel().episodes(
            [
                trace("4" * 32, "q_a", status="failed"),
                trace("5" * 32, "q_b", status="failed"),
                trace("6" * 32, "q_c", status="failed"),
            ]
        )
        produced, held = funnel().patterns(episodes)
        self.assertEqual(produced, [])
        self.assertIn("没有成功的运行", held[0]["reason"])


class PromotionGateTest(unittest.TestCase):
    def _candidate(self, **overrides: Any) -> dict[str, Any]:
        candidate = {
            "promotion_id": "promo-x",
            "target_kind": "domain_skill",
            "component": "skill-hr_360",
            "component_version": "skill-v2",
            "domains": ["hr_org"],
            "status": "succeeded",
            "baseline": {"pass_rate": 0.79, "p95_latency_ms": 1250},
            "candidate": {"pass_rate": 0.86, "p95_latency_ms": 900},
            "promoted_at": "2026-12-09T04:00:00Z",
            "note": "延迟下降 28%",
        }
        candidate.update(overrides)
        return candidate

    def decide(self, candidate: dict[str, Any]) -> tuple[list[Entry], list[dict[str, Any]]]:
        instance = funnel()
        instance.candidates = [candidate]
        return instance.promotions(())

    def test_latency_gate_alone_is_enough_for_a_domain_skill(self) -> None:
        verified, decisions = self.decide(self._candidate())
        self.assertTrue(decisions[0]["promoted"])
        self.assertEqual([entry.id for entry in verified], ["exp-verified-promo-x"])
        self.assertEqual(verified[0].scope, "department")
        self.assertEqual(verified[0].department, DEPARTMENT)
        self.assertEqual(verified[0].promotion["policy_version"], "exp-v1")

    def test_marginal_gain_is_refused_and_stays_at_the_pattern_stage(self) -> None:
        verified, decisions = self.decide(
            self._candidate(baseline={"pass_rate": 0.9, "p95_latency_ms": 1000},
                            candidate={"pass_rate": 0.91, "p95_latency_ms": 960})
        )
        self.assertEqual(verified, [])
        self.assertIn("未达", decisions[0]["reasons"][0])

    def test_failure_of_the_candidate_run_blocks_promotion_whatever_the_metrics(self) -> None:
        verified, decisions = self.decide(
            self._candidate(status="failed",
                            baseline={"pass_rate": 0.6, "p95_latency_ms": 1500},
                            candidate={"pass_rate": 0.99, "p95_latency_ms": 600})
        )
        self.assertEqual(verified, [])
        self.assertIn("失败不得晋升", decisions[0]["reasons"][0])

    def test_cross_domain_policy_needs_two_validated_domains(self) -> None:
        single, decisions = self.decide(
            self._candidate(target_kind="policy", domains=["hr_org"],
                            baseline={"pass_rate": 0.7, "p95_latency_ms": 1100},
                            candidate={"pass_rate": 0.95, "p95_latency_ms": 700})
        )
        self.assertEqual(single, [])
        self.assertIn("跨域策略需在 2 个不同的已登记业务域验证", decisions[0]["reasons"][0])

        # 同一个域写两遍不是第二个业务域：判定看去重后仍已登记的域。
        duplicated, decisions = self.decide(
            self._candidate(target_kind="policy", domains=["hr_org", "hr_org"],
                            baseline={"pass_rate": 0.7, "p95_latency_ms": 1100},
                            candidate={"pass_rate": 0.95, "p95_latency_ms": 700})
        )
        self.assertEqual(duplicated, [])
        self.assertIn("跨域策略需在 2 个不同的已登记业务域验证", decisions[0]["reasons"][0])
        self.assertEqual(decisions[0]["validated_domains"], ["hr_org"])

        ghost, decisions = self.decide(
            self._candidate(target_kind="policy", domains=["hr_org", "ghost_domain"],
                            baseline={"pass_rate": 0.7, "p95_latency_ms": 1100},
                            candidate={"pass_rate": 0.95, "p95_latency_ms": 700})
        )
        self.assertEqual(ghost, [])
        self.assertIn("未在版本化种子中登记", decisions[0]["reasons"][0])

        wide, decisions = self.decide(
            self._candidate(target_kind="policy", domains=["hr_org", "contract_ops"],
                            baseline={"pass_rate": 0.7, "p95_latency_ms": 1100},
                            candidate={"pass_rate": 0.95, "p95_latency_ms": 700})
        )
        self.assertTrue(decisions[0]["promoted"])
        self.assertEqual(wide[0].scope, "public")
        self.assertEqual(decisions[0]["validated_domains"], ["contract_ops", "hr_org"])

    def test_policy_thresholds_come_from_the_versioned_seed(self) -> None:
        strict = Policy.from_seed(
            {"policy": {"episode_max_tokens": 300, "pattern_min_questions": 5,
                        "desensitization_version": "redact-v9",
                        "promotion": {"require_success": True,
                                      "domain_skill": {"pass_rate_gain_pp": 12, "latency_reduction_ratio": 0.35},
                                      "policy": {"min_domains": 3}}}}
        )
        self.assertEqual(
            (strict.episode_max_tokens, strict.pattern_min_questions, strict.pass_rate_gain_pp,
             strict.latency_reduction_ratio, strict.min_policy_domains, strict.desensitization_version),
            (300, 5, 12.0, 0.35, 3, "redact-v9"),
        )
        self.assertEqual(
            (Policy.from_seed({}).pass_rate_gain_pp, Policy.from_seed({}).latency_reduction_ratio),
            (8.0, 0.2),
            "an omitted gate keeps the documented threshold rather than zero",
        )


class GrantTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.settings = dataclasses.replace(Settings.from_env(), store_backend="memory")

    def entry(self, **overrides: Any) -> Entry:
        base = {
            "id": "exp-x", "stage": "episode", "kind": "episode", "title": "t", "summary": "s",
            "domains": ("hr_org",), "scope": "public", "updated_at": "2026-12-06T00:00:00Z",
            "tenant": "T_ACME",
        }
        base.update(overrides)
        return Entry(**base)  # type: ignore[arg-type]

    def grant(self, role: str) -> ExperienceGrant:
        subject, label = DEMO_IDENTITIES.get(role, (f"demo-{role}", role))
        return scope_for(self.settings, Identity(subject, label, role))

    def test_scopes_come_from_the_role_table_and_nothing_else(self) -> None:
        self.assertEqual(self.grant("operator").scopes, ("public", "personal"))
        self.assertEqual(self.grant("domain_analyst").scopes, ("public", "personal", "department"))
        self.assertEqual(self.grant("evaluator").scopes, ("public",))
        self.assertEqual(self.grant("tenant_b_operator").tenant, "T_BRIDGE")

    def test_role_without_experience_scope_is_refused_before_any_read(self) -> None:
        # ``viewer`` exists in the same versioned table (it may read the ontology plane) but is
        # listed without experience scope, so browsing must be refused rather than answered empty.
        from agent_ontology_rsi.experience_center.contracts import ScopeForbidden

        with self.assertRaises(ScopeForbidden) as caught:
            self.grant("viewer")
        self.assertIn("未获得任何经验作用域", str(caught.exception))

    def test_public_personal_and_department_boundaries(self) -> None:
        operator = self.grant("operator")
        analyst = self.grant("domain_analyst")
        personal = self.entry(scope="personal", owner_subject="demo-operator")
        department = self.entry(scope="department", department=DEPARTMENT)

        self.assertTrue(operator.reads(self.entry()))
        self.assertTrue(operator.reads(personal))
        self.assertFalse(operator.reads(department), "operator has no department scope")
        self.assertTrue(analyst.reads(department))
        self.assertFalse(
            self.grant("evaluator").reads(personal),
            "public scope does not reach a personal note",
        )

    def test_other_tenant_and_unowned_personal_are_both_invisible(self) -> None:
        operator = self.grant("operator")
        self.assertFalse(operator.reads(self.entry(tenant="T_BRIDGE")))
        self.assertFalse(operator.reads(self.entry(scope="personal", owner_subject="demo-someone-else")))
        self.assertFalse(self.grant("tenant_b_operator").reads(self.entry(tenant="T_ACME")))

    def test_replay_handle_is_only_released_inside_the_boundary(self) -> None:
        operator = self.grant("operator")
        analyst = self.grant("domain_analyst")
        personal = self.entry(scope="personal", owner_subject="demo-operator")
        department = self.entry(scope="department", department=DEPARTMENT)
        self.assertFalse(operator.replays(self.entry()), "public experience is cited by label only")
        self.assertTrue(operator.replays(personal))
        self.assertTrue(analyst.replays(department))
        self.assertFalse(operator.replays(department))

    def test_trace_replay_boundary_is_the_stamped_provenance_not_the_known_id(self) -> None:
        """The same tenant/department/owner test as :meth:`reads`, answered against trace columns.

        A caller who already holds the ``trace_id`` is exactly the case the acceptance probe
        drives, so knowing the handle must buy nothing: only the write-time scope decides.
        """
        operator = self.grant("operator")
        analyst = self.grant("domain_analyst")
        department_run = {
            "visibility": "department", "tenant": "T_ACME",
            "owner_subject": "demo-domain-analyst", "owner_department": DEPARTMENT,
        }
        self.assertTrue(analyst.reads_trace(department_run))
        self.assertFalse(operator.reads_trace(department_run), "no department scope, no replay")
        self.assertTrue(
            operator.reads_trace({**department_run, "visibility": "public"}),
            "a public run keeps the old open entry point",
        )
        self.assertFalse(
            analyst.reads_trace({**department_run, "owner_department": "华东销售部"}),
            "a department the caller is not in stays closed",
        )
        self.assertFalse(
            analyst.reads_trace({**department_run, "tenant": "T_BRIDGE"}),
            "another tenant's run is refused even with matching visibility",
        )
        personal = {
            "visibility": "personal", "tenant": "T_ACME",
            "owner_subject": "demo-domain-analyst", "owner_department": DEPARTMENT,
        }
        self.assertTrue(analyst.reads_trace(personal))
        self.assertFalse(operator.reads_trace(personal))

    def test_an_unattributed_row_is_neither_public_nor_belonging_to_anyone(self) -> None:
        """A default ``public`` stamp on a row nobody stamped is an absence of evidence, not proof.

        The seed still bounds what it states: a question the seed declares department remains
        replayable inside that department, while a question declared public has nothing left to
        decide its origin, so no identity holding the handle may read it.  Questions outside the
        governed set are the pre-iteration-5 public Demo contract and keep reading anonymously.
        """
        scopes = shipped_scopes(self.settings)
        unattributed_cross_domain = {
            "question_id": "q_d05_cross_domain", "tenant": "", "owner_subject": "",
            "owner_role": "", "owner_department": "", "visibility": "public",
            "effective_domains": [],
        }
        self.assertTrue(scopes.origin_unknown(unattributed_cross_domain))
        self.assertEqual(
            honoured_trace_visibility(self.settings, unattributed_cross_domain),
            UNKNOWN_ORIGIN,
            "未知来源不是一个可放宽的作用域，而是停止复用的结论",
        )
        for role in ("domain_analyst", "operator", "tenant_b_operator", "evaluator"):
            self.assertFalse(
                self.grant(role).reads_trace(unattributed_cross_domain, self.settings),
                f"{role} may not replay a trajectory whose origin the server cannot state",
            )
        unattributed_headcount = {**unattributed_cross_domain, "question_id": "q_d05_hr_headcount"}
        self.assertFalse(scopes.origin_unknown(unattributed_headcount), "题面声明仍是可信事实")
        self.assertTrue(self.grant("domain_analyst").reads_trace(unattributed_headcount, self.settings))
        self.assertFalse(self.grant("operator").reads_trace(unattributed_headcount, self.settings))
        legacy_demo = {**unattributed_cross_domain, "question_id": "q_east_2026_signed"}
        self.assertFalse(scopes.origin_unknown(legacy_demo), "旧版本公开契约的题目不受迭代 5 边界约束")
        self.assertEqual(honoured_trace_visibility(self.settings, legacy_demo), "public")
        self.assertTrue(self.grant("operator").reads_trace(legacy_demo, self.settings))


class ProjectionTest(unittest.TestCase):
    def test_summary_never_carries_evidence_and_detail_never_grows_fields(self) -> None:
        entry = Entry(
            id="exp-y", stage="episode", kind="episode", title="t", summary="s",
            domains=("hr_org",), scope="public", updated_at="2026-12-06T00:00:00Z",
            evidence=(Evidence(id="ev-1", label="label", trace_id="t" * 32),),
        )
        self.assertEqual(
            sorted(entry_from(entry, detail=False, trace_ids=True)),
            ["domains", "id", "scope", "stage", "summary", "title", "updated_at"],
        )
        trimmed = entry_from(entry, detail=True, trace_ids=False)
        self.assertIsNone(trimmed["evidence"][0]["trace_id"])
        self.assertEqual(
            sorted(entry_from(entry, detail=True, trace_ids=True)["evidence"][0]),
            ["id", "label", "trace_id"],
        )


class HttpContractTest(unittest.TestCase):
    """The browse face over a funnel that was fed real runs.

    The trajectories come from :class:`RunHarness` against the same in-memory store the app is
    handed, so ``experience → trace`` replay is closed end to end rather than stubbed: an episode
    that cites a handle must resolve through ``GET /api/traces/{id}`` for the caller allowed to see
    it and must not be cited at all for the caller who is not.
    """

    @classmethod
    def setUpClass(cls) -> None:
        cls.tmp = Path(tempfile.mkdtemp(prefix="d05-exp-test-"))
        cls.settings = dataclasses.replace(
            Settings.from_env(),
            store_backend="memory",
            experience_dir=cls.tmp,
            observability_enabled=False,
            frame_pacing_ms=0,
        )
        cls.store = build_store(cls.settings)
        harness = RunHarness(
            settings=cls.settings,
            store=cls.store,
            observability=Observability.install(
                enabled=False,
                endpoint=cls.settings.otel_endpoint,
                service_name=cls.settings.service_name,
            ),
        )
        for question_id, role in (
            ("q_d05_caliber_fix", "operator"),
            ("q_d05_cross_domain", "domain_analyst"),
            ("q_d05_temporal", "domain_analyst"),
            ("q_d05_hr_headcount", "domain_analyst"),
            ("q_east_2026_signed", "operator"),  # declared in the run seed, not in the experience seed
        ):
            subject, label = DEMO_IDENTITIES[role]
            asyncio.run(harness.collect(question_id, identity=Identity(subject, label, role)))
        cls.published = plane.build(cls.settings, cls.store, limit=200)
        app.state.settings = cls.settings
        app.state.store = cls.store
        app.state.experience = JsonlExperienceStore(cls.tmp)
        cls.client = TestClient(app)

    def header(self, role: str) -> dict[str, str]:
        return {"Authorization": f"Bearer {mint(self.settings, role)}"}

    def test_missing_and_forged_credentials_are_401(self) -> None:
        self.assertEqual(self.client.get("/api/experience").status_code, 401)
        self.assertEqual(
            self.client.get("/api/experience", headers={"Authorization": "Bearer forged"}).status_code,
            401,
        )
        self.assertEqual(
            self.client.get("/api/experience/exp-episode-operator-note").status_code,
            401,
            "detail and list share the auth gate",
        )

    def test_identity_without_any_readable_entry_is_403(self) -> None:
        response = self.client.get("/api/experience", headers=self.header("tenant_b_operator"))
        self.assertEqual(response.status_code, 403)
        self.assertIn("没有可浏览的经验条目", response.json()["detail"])

    def test_invalid_filters_are_422(self) -> None:
        for query in ("stage=bogus", "limit=0", "limit=abc", "limit=9999"):
            with self.subTest(query=query):
                self.assertEqual(
                    self.client.get(f"/api/experience?{query}", headers=self.header("operator")).status_code,
                    422,
                )

    def test_list_body_is_the_shared_experience_summary_shape(self) -> None:
        body = self.client.get("/api/experience", headers=self.header("operator")).json()
        self.assertEqual(sorted(body), ["available_stages", "entries", "limit", "stage"])
        self.assertEqual(body["available_stages"], ["episode", "pattern", "verified"])
        self.assertEqual(body["stage"], "all")
        for row in body["entries"]:
            self.assertEqual(
                sorted(row),
                ["domains", "id", "scope", "stage", "summary", "title", "updated_at"],
            )
            self.assertNotIn("owner_subject", row)

    def test_stage_and_limit_filters_apply_after_authorization(self) -> None:
        operator = self.client.get("/api/experience?stage=verified", headers=self.header("operator")).json()
        self.assertEqual([row["id"] for row in operator["entries"]], ["exp-verified-caliber-repair"])
        self.assertEqual(operator["stage"], "verified")
        analyst = self.client.get("/api/experience?stage=verified", headers=self.header("domain_analyst")).json()
        self.assertIn("exp-verified-promo-d05-skill-hr-latency", [row["id"] for row in analyst["entries"]])
        limited = self.client.get("/api/experience?limit=2", headers=self.header("domain_analyst")).json()
        self.assertEqual(len(limited["entries"]), 2)
        self.assertEqual(limited["limit"], 2)

    def test_out_of_scope_and_unknown_ids_answer_identically_with_404(self) -> None:
        for entry_id in ("does-not-exist", "exp-episode-hr-org-alignment"):
            with self.subTest(entry_id=entry_id):
                self.assertEqual(
                    self.client.get(f"/api/experience/{entry_id}", headers=self.header("operator")).status_code,
                    404,
                    "a department entry must not look different from a missing one to operator",
                )

    def test_detail_adds_evidence_metrics_promotion_and_trims_public_handles(self) -> None:
        detail = self.client.get(
            "/api/experience/exp-verified-caliber-repair", headers=self.header("operator")
        ).json()
        self.assertEqual(
            sorted(detail),
            ["domains", "evidence", "id", "metrics", "promotion", "scope", "stage", "summary", "title", "updated_at"],
        )
        self.assertTrue(detail["evidence"])
        self.assertIsNone(
            next((item["trace_id"] for item in detail["evidence"] if item["trace_id"]), None),
            "public experience releases labels, never replay handles",
        )

    def test_personal_note_reaches_only_its_owner_and_is_scrubbed_anyway(self) -> None:
        owner = self.client.get(
            "/api/experience/exp-episode-operator-note", headers=self.header("operator")
        )
        self.assertEqual(owner.status_code, 200)
        body = owner.json()
        for needle in ("EMP0001", "zhangsan@example.com"):
            self.assertNotIn(needle, json.dumps(body, ensure_ascii=False))
        self.assertIn("employee_no", body["metrics"]["redacted_kinds"])
        self.assertEqual(
            self.client.get(
                "/api/experience/exp-episode-operator-note", headers=self.header("evaluator")
            ).status_code,
            404,
            "public scope does not turn into someone else's personal note",
        )

    def test_derived_department_episode_replays_through_the_existing_trace_endpoint(self) -> None:
        self.assertGreater(self.published["stages"]["episodes"], 0, "the seeded runs must reach the episode stage")
        listed = self.client.get(
            "/api/experience?stage=episode", headers=self.header("domain_analyst")
        ).json()["entries"]
        handles = []
        for row in listed:
            evidence = self.client.get(
                f"/api/experience/{row['id']}", headers=self.header("domain_analyst")
            ).json()["evidence"]
            handle = next((item["trace_id"] for item in evidence if item.get("trace_id")), None)
            if handle:
                handles.append(handle)
                traced = self.client.get(f"/api/traces/{handle}", headers=self.header("domain_analyst"))
                self.assertEqual(traced.status_code, 200)
                self.assertIn("events", traced.json())
        self.assertTrue(handles, "an episode citing a real run must stay replayable")

    def test_a_department_entry_never_cites_a_handle_the_boundary_cannot_replay(self) -> None:
        """The evidence handle and the entry scope are decided by the same server-side truth.

        Hiding the handle in the detail payload is not the boundary: an experience entry that is
        published department-wide must not be backed by a trajectory anyone can replay anonymously,
        or the scope on the card is decoration.
        """
        checked = 0
        for row in self.client.get("/api/experience", headers=self.header("domain_analyst")).json()["entries"]:
            if row["scope"] != "department":
                continue
            detail = self.client.get(f"/api/experience/{row['id']}", headers=self.header("domain_analyst")).json()
            for item in detail["evidence"]:
                handle = item.get("trace_id")
                if not handle:
                    continue
                checked += 1
                self.assertEqual(
                    self.client.get(f"/api/traces/{handle}", headers=self.header("operator")).status_code,
                    404,
                    f"{row['id']} is department-scoped, so {handle} cannot be an open read",
                )
                self.assertEqual(
                    self.client.get(f"/api/traces/{handle}", headers=self.header("tenant_b_operator")).status_code,
                    404,
                )
                self.assertEqual(self.client.get(f"/api/traces/{handle}").status_code, 401)
                self.assertEqual(
                    self.client.get(f"/api/traces/{handle}", headers=self.header("domain_analyst")).status_code,
                    200,
                )
        self.assertGreater(checked, 0, "the seeded department entries must cite real handles")

    def test_a_row_written_before_the_provenance_columns_is_still_bounded_by_the_seed(self) -> None:
        """迁移 0010 之前的历史行没有可考的章，但题目的声明仍然是服务端事实。

        把它们一律当作 public 会让一条部门题目的旧轨迹谁都能回放；题目已声明非公开时，
        读侧继续按种子的域归属收紧，既不需要改动历史数据，也不依赖前端隐藏句柄。
        """
        handle = self._row("q_d05_hr_headcount")["trace_id"]
        stamped = self.strip_provenance(handle)
        try:
            self.assertEqual(
                self.client.get(f"/api/traces/{handle}", headers=self.header("domain_analyst")).status_code,
                200,
                "the domain's owning department keeps reading its own data",
            )
            self.assertEqual(self.client.get(f"/api/traces/{handle}").status_code, 401)
            for role in ("operator", "tenant_b_operator", "evaluator"):
                self.assertEqual(
                    self.client.get(f"/api/traces/{handle}", headers=self.header(role)).status_code,
                    404,
                    role,
                )
        finally:
            self.store.trajectories[handle].update(stamped)

    def strip_provenance(self, handle: str) -> dict[str, Any]:
        """Rewrite one row as if migration 0010 had never run, and return what to restore."""
        entry = self.store.trajectories[handle]
        stamped = {key: entry[key] for key in PROVENANCE_KEYS}
        entry.update(
            {
                "tenant": "",
                "owner_subject": "",
                "owner_role": "",
                "owner_department": "",
                "visibility": "public",
                "effective_domains": [],
            }
        )
        return stamped

    def test_an_unattributed_iteration5_trace_replays_for_no_one(self) -> None:
        """没有来源章的迭代 5 轨迹：越界要拒，无凭据也要拒，但数据本身保留。

        默认章 ``public`` 只代表"当时没有盖过章"：一条真实的跨域运行读过人力数据、一次另一租户
        被拒的运行，都会以同样的面目出现在旧卷里，而题面声明公开既不能证明它只读了公开域，也不能
        证明它属于本租户。因此任何持有句柄的身份都是 404，匿名与伪造凭据是 401，轨迹与事件仍留在
        库里等待可信依据。
        """
        handle = self._row("q_d05_cross_domain")["trace_id"]
        stamped = self.strip_provenance(handle)
        try:
            self.assertEqual(
                honoured_trace_visibility(self.settings, self.store.trace(handle)),
                UNKNOWN_ORIGIN,
            )
            self.assertEqual(self.client.get(f"/api/traces/{handle}").status_code, 401, "无凭据不再白拿未知来源")
            self.assertEqual(
                self.client.get(f"/api/traces/{handle}", headers={"Authorization": "Bearer forged"}).status_code,
                401,
            )
            for role in ("domain_analyst", "operator", "tenant_b_operator", "evaluator"):
                self.assertEqual(
                    self.client.get(f"/api/traces/{handle}", headers=self.header(role)).status_code,
                    404,
                    f"{role} must not inherit an origin the server never stamped",
                )
            stored = self.store.trace(handle)
            self.assertTrue(stored["events"], "拒绝复用不等于删除受限数据")
        finally:
            self.store.trajectories[handle].update(stamped)

    def test_a_pre_iteration5_demo_trace_keeps_reading_anonymously(self) -> None:
        """确属旧版本公开契约的历史轨迹仍无凭据可读：收紧的是未知来源，不是"旧"本身。"""
        handle = self._row("q_east_2026_signed")["trace_id"]
        stamped = self.strip_provenance(handle)
        try:
            self.assertEqual(self.client.get(f"/api/traces/{handle}").status_code, 200)
            self.assertEqual(
                self.client.get(f"/api/traces/{handle}", headers=self.header("operator")).status_code,
                200,
            )
        finally:
            self.store.trajectories[handle].update(stamped)

    def _row(self, question_id: str, tenant: str = "T_ACME") -> dict[str, Any]:
        return next(
            row
            for row in self.store.recent_traces(50)
            if row["question_id"] == question_id and row["tenant"] == tenant
        )

    def test_restricted_trace_replays_only_for_the_boundary_that_owns_it(self) -> None:
        """The shared contract for ``GET /api/traces/{id}``, driven by the handle alone.

        Knowing the identifier is worth nothing: the write-time provenance columns decide.  A
        missing or forged credential is ``401``, an identity that may not read it is ``404`` —
        the same answer as an unknown id — and an authorized read returns the original events.
        """
        row = self._row("q_d05_hr_headcount")
        self.assertEqual(row["visibility"], "department", "the seed declares this run department")
        self.assertEqual(row["owner_department"], DEPARTMENT)
        handle = row["trace_id"]

        granted = self.client.get(f"/api/traces/{handle}", headers=self.header("domain_analyst"))
        self.assertEqual(granted.status_code, 200)
        self.assertEqual(granted.json()["envelope"]["trace_id"], handle)
        self.assertTrue(granted.json()["events"], "the original events structure survives")
        for role in ("operator", "tenant_b_operator", "security_reviewer"):
            with self.subTest(role=role):
                self.assertEqual(
                    self.client.get(f"/api/traces/{handle}", headers=self.header(role)).status_code,
                    404,
                    "another department, another tenant, and a scopeless role all answer like a missing id",
                )
        self.assertEqual(self.client.get(f"/api/traces/{handle}").status_code, 401, "anonymous is refused outright")
        self.assertEqual(
            self.client.get(
                f"/api/traces/{handle}", headers={"Authorization": f"Bearer {mint(self.settings, 'domain_analyst')}x"}
            ).status_code,
            401,
            "a forged token never degrades into the default scope",
        )

    def test_public_trace_keeps_the_anonymous_entry_point(self) -> None:
        row = self._row("q_d05_caliber_fix")
        self.assertEqual(row["visibility"], "public")
        self.assertEqual(self.client.get(f"/api/traces/{row['trace_id']}").status_code, 200)
        self.assertEqual(self.client.get("/api/traces/" + "0" * 32).status_code, 404)
        self.assertEqual(
            self.client.get("/api/traces/" + "0" * 32, headers=self.header("operator")).status_code,
            404,
            "an unknown id is 404 for an authorized caller too",
        )

    def test_a_refused_run_in_another_tenant_stays_out_of_this_tenants_experience(self) -> None:
        """The funnel isolates by stamped tenant, not by the question it recognises.

        ``q_d05_cross_domain`` is a registered T_ACME question, so the old funnel filed the
        refused T_BRIDGE run beside the authorized one; the tenant column now separates them.
        """
        subject, label = DEMO_IDENTITIES["tenant_b_operator"]
        result = asyncio.run(
            RunHarness(
                settings=self.settings,
                store=self.store,
                observability=Observability.install(
                    enabled=False,
                    endpoint=self.settings.otel_endpoint,
                    service_name=self.settings.service_name,
                ),
            ).collect("q_d05_cross_domain", identity=Identity(subject, label, "tenant_b_operator"))
        )
        self.assertEqual(result["terminal"], "run_error", "no grant survives the foreign tenant")
        refused = next(row for row in self.store.recent_traces(50) if row["trace_id"] == result["trace_id"])
        self.assertEqual(refused["tenant"], "T_BRIDGE")
        self.assertEqual(refused["effective_domains"], [], "nothing was actually authorized")
        produced, held = ExperienceFunnel(self.settings).episodes([refused])
        self.assertEqual(produced, [])
        self.assertIn("按租户隔离", held[0]["reason"])
        for role in ("operator", "domain_analyst", "evaluator"):
            self.assertEqual(
                self.client.get(
                    f"/api/traces/{result['trace_id']}", headers=self.header(role)
                ).status_code,
                404,
                f"{role}: 另一租户的运行痕迹不是本租户可回放的公开样本",
            )
        self.assertEqual(
            self.client.get(f"/api/traces/{result['trace_id']}").status_code,
            401,
            "带外来租户来源的行不再走匿名旧入口",
        )

        authorized = self._row("q_d05_cross_domain", tenant="T_ACME")
        self.assertEqual(authorized["tenant"], "T_ACME")
        self.assertEqual(
            sorted(authorized["effective_domains"]),
            ["contract_ops", "hr_org"],
            "the analyst really holds both domains",
        )
        published, refused_again = ExperienceFunnel(self.settings).episodes([authorized])
        self.assertEqual([entry.domains for entry in published], [("contract_ops", "hr_org")])
        self.assertEqual(refused_again, [])


class RepositoryTest(unittest.TestCase):
    def test_roundtrip_and_newest_write_wins(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = JsonlExperienceStore(Path(tmp), writer=True)
            base = dict(
                id="exp-r", stage="pattern", kind="pattern", title="t", summary="s",
                domains=("hr_org",), scope="public", updated_at="2026-12-06T00:00:00Z", tenant="T_ACME",
            )
            store.replace_all([Entry(**base)])  # type: ignore[arg-type]
            store.replace_all([Entry(**{**base, "summary": "s2", "domains": ("hr_org", "contract_ops")})])
            reader = JsonlExperienceStore(Path(tmp))
            self.assertEqual(len(reader.entries()), 1)
            self.assertEqual(reader.get("exp-r").summary, "s2")
            self.assertEqual(decode(encode(reader.get("exp-r"))), reader.get("exp-r"))

    def test_reader_identity_cannot_write(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(ExperienceStoreUnavailable):
                JsonlExperienceStore(Path(tmp)).replace_all([])


class PlaneVerifyTest(unittest.TestCase):
    def test_offline_verifier_passes_and_is_deterministic(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            settings = dataclasses.replace(
                Settings.from_env(), store_backend="memory", experience_dir=Path(tmp)
            )
            store = build_store(settings)
            first = plane.verify(settings, store, limit=200)
            second = plane.verify(settings, store, limit=200)
            self.assertTrue(first["ok"], [c for c in first["checks"] if not c["passed"]])
            self.assertEqual(first["published"], second["published"])
            self.assertTrue(all(check["passed"] for check in second["checks"]))
            self.assertGreaterEqual(len(first["checks"]), 12)


if __name__ == "__main__":
    unittest.main()
