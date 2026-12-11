"""Stable-kernel invariants: what a passing run cannot show a reviewer.

Deliverable 1 claims five properties of the kernel — declared-version binding, the bundle∩role
grant, inheritance-with-only-narrowing for sub-agents, the caliber that survives compression, and
a reply that cannot reach the outward text stream before it is verified.  A green run demonstrates
none of them on its own, so these cases interrogate the seams directly, on one real assembled run.

:func:`agent_ontology_rsi.kernel.verify.verify_kernel` is the same interrogation packaged as the
re-runnable offline entry point (``cli kernel-verify``); the cases here are the per-claim versions
of it, plus the directions that entry point only summarises — a widened child grant must *raise*,
and a staged final answer must be swallowed rather than truncated.
"""

from __future__ import annotations

import asyncio
import dataclasses
import shutil
import tempfile
import unittest
from pathlib import Path
from typing import Any

from agentscope.event import ReplyEndEvent, TextBlockDeltaEvent

from agent_ontology_rsi.contracts import KernelEventName
from agent_ontology_rsi.harness import load_harness_assets
from agent_ontology_rsi.identity import DEMO_IDENTITIES, Identity
from agent_ontology_rsi.kernel.assembly import build_governed_run
from agent_ontology_rsi.kernel.assets import PolicyAssemblyError, assert_kernel_invariants
from agent_ontology_rsi.kernel.middlewares import HardRulePinning
from agent_ontology_rsi.kernel.permissions import (
    WideningAttempt,
    assert_no_widening,
    kernel_decision,
    narrow_grant,
)
from agent_ontology_rsi.kernel.team import TeamCapacity, TeamRouter
from agent_ontology_rsi.kernel.verification import AnswerBlocked, AnswerGate, AnswerVerifier, RunEvidence
from agent_ontology_rsi.kernel.verify import verify_kernel
from agent_ontology_rsi.runtime import Settings
from agent_ontology_rsi.script import DemoScript
from agent_ontology_rsi.store import build_store
from agent_ontology_rsi.tools import RunCollector

QUESTION = "q_d05_cross_domain"
ROLE = "domain_analyst"
# Denied by the release bundle itself (team-v1 forbidden_tools), so no role can reach them.
BUNDLE_DENIED = ("write_business_fact", "publish_ontology_patch", "drop_snapshot")
# A domain and a tool that exist nowhere in the bundle: the widening probe.
WIDE_DOMAIN = "finance_warehouse"
WIDE_TOOL = "drop_business_table"


def _identity(role: str) -> Identity:
    subject, label = DEMO_IDENTITIES[role]
    return Identity(subject=subject, label=label, role=role)


def assemble(question_id: str = QUESTION, role: str = ROLE):
    settings = dataclasses.replace(Settings.from_env(), store_backend="memory")
    assets = load_harness_assets(settings)
    store = build_store(settings)
    row = store.question(question_id)
    script = DemoScript.parse(row.script, scenario=row.scenario)
    run = build_governed_run(
        settings=settings,
        assets=assets,
        store=store,
        row=row,
        script=script,
        collector=RunCollector(),
        envelope=row.envelope_fields("kernel-verify"),
        identity=_identity(role),
    )
    return settings, assets, store, row, run


class SharedRun:
    """One assembled run for the whole module: assembly is the expensive part."""

    holder: dict[str, Any] = {}

    @classmethod
    def get(cls):
        if not cls.holder:
            settings, assets, store, row, run = assemble()
            cls.holder = {
                "settings": settings,
                "assets": assets,
                "store": store,
                "row": row,
                "run": run,
                "grant": run.grant,
            }
        return cls.holder


class KernelVerifyCommandTest(unittest.TestCase):
    def test_offline_entry_point_answers_every_kernel_claim(self) -> None:
        settings, _, store, _, _ = assemble()
        report = verify_kernel(settings, store)
        self.assertTrue(report["ok"], [check for check in report["checks"] if not check["passed"]])
        self.assertEqual(
            [check["name"] for check in report["checks"]],
            [
                "run-bound-to-declared-versions",
                "grant-is-bundle-intersection",
                "hard-rules-bound-to-scope",
                "narrowing-never-widens",
                "kernel-refuses-ungoverned-calls",
                "compression-retains-caliber",
                "unverified-answer-cannot-be-released",
                "policy-cannot-add-capability",
            ],
        )
        self.assertTrue(all(check["detail"] for check in report["checks"]), "every check states its evidence")
        self.assertEqual(report["account"]["binding"]["release_bundle_id"], "R_iter5")

    def test_entry_point_is_role_aware(self) -> None:
        settings, _, store, _, _ = assemble()
        operator = verify_kernel(settings, store, question_id="q_east_2026_signed", role="operator")
        self.assertTrue(operator["ok"], [c for c in operator["checks"] if not c["passed"]])
        self.assertEqual(operator["account"]["grant"]["experience_scopes"], ["public", "personal"])


class DeclaredVersionBindingTest(unittest.TestCase):
    def test_run_is_bound_to_named_versions_of_every_component(self) -> None:
        run = SharedRun.get()["run"]
        versions = run.binding.versions()
        for component in ("intent_routing", "planning", "multi_agent_team", "verification", "context_engineering"):
            self.assertIn(component, versions)
            self.assertTrue(str(versions[component]).endswith("-v1"))
        self.assertTrue(run.binding.release_bundle_id)
        self.assertTrue(run.binding.harness_version)

    def test_grant_carries_the_same_anchors_the_binding_declares(self) -> None:
        holder = SharedRun.get()
        grant, binding = holder["grant"], holder["run"].binding
        self.assertEqual(grant.release_bundle_id, binding.release_bundle_id)
        self.assertEqual(grant.scope.tenant, binding.tenant)
        self.assertTrue(grant.scope_hash.startswith("sha256:"))


class BundleIntersectionTest(unittest.TestCase):
    def test_every_granted_tool_is_registered_by_the_bundle(self) -> None:
        holder = SharedRun.get()
        binding = holder["run"].binding
        for tool in holder["grant"].scope.tools:
            self.assertTrue(binding.has_tool(tool), f"{tool} is granted but not registered")

    def test_bundle_denied_tools_are_never_granted_to_any_role(self) -> None:
        settings = dataclasses.replace(Settings.from_env(), store_backend="memory")
        store = build_store(settings)
        row = store.question(QUESTION)
        for role in ("operator", "domain_analyst", "evaluator"):
            _, _, _, _, run = assemble(role=role)
            granted = set(run.grant.scope.tools)
            self.assertFalse(
                granted & set(BUNDLE_DENIED),
                f"role {role} reached a tool the release bundle forbids: {granted & set(BUNDLE_DENIED)}",
            )
            self.assertTrue(set(run.grant.denied_tools) >= set(BUNDLE_DENIED) - granted)

    def test_hard_rules_stay_inside_the_granted_domains(self) -> None:
        holder = SharedRun.get()
        grant = holder["grant"]
        self.assertTrue(grant.hard_rules)
        for rule in grant.hard_rules:
            self.assertIn(rule.domain, grant.scope.domains)
            self.assertTrue(rule.rule_id.startswith("rule:"))

    def test_unregistered_domains_are_refused_at_load_time(self) -> None:
        holder = SharedRun.get()
        assets = holder["assets"]
        self.assertTrue(set(holder["grant"].scope.domains) <= set(assets.domains()))


class KernelInvariantTest(unittest.TestCase):
    """A guard may be narrowed by permission, never switched off by configuration.

    The acceptance probe copied the registered policy set, set ``block_until_verified`` and
    ``pin_hard_rules`` to false, and got ``done`` with unverified text plus a compression probe that
    pinned nothing.  Both layers refuse that copy: the loader, so no run can be assembled from it,
    and each guard constructor, so the check does not depend on the asset having come from disk.
    """

    GUARDS = (
        ("verification", "verification.yaml", "block_until_verified"),
        ("context_engineering", "context.yaml", "pin_hard_rules"),
    )

    def _refused(self, component: str, key: str, policy: dict) -> None:
        with self.assertRaises(PolicyAssemblyError) as caught:
            assert_kernel_invariants(component, policy)
        self.assertIn(key, str(caught.exception))
        self.assertIn("不变量", str(caught.exception))

    def test_the_registered_policy_keeps_every_guard_on(self) -> None:
        assets = SharedRun.get()["assets"]
        for component, _, key in self.GUARDS:
            with self.subTest(component=component):
                self.assertTrue(assets.policy(component).body[key])
                self.assert_kernel_ok(component, assets.policy(component).body)

    def assert_kernel_ok(self, component: str, policy: dict) -> None:
        assert_kernel_invariants(component, policy)  # must not raise

    def test_weakening_a_guard_in_a_copied_asset_set_is_refused_before_assembly(self) -> None:
        base = dataclasses.replace(Settings.from_env(), store_backend="memory")
        for component, filename, key in self.GUARDS:
            with self.subTest(component=component), tempfile.TemporaryDirectory() as tmp:
                copied = Path(tmp) / "assets"
                shutil.copytree(base.harness_assets_dir, copied)
                path = copied / "policies" / filename
                body = path.read_text(encoding="utf-8")
                self.assertIn(f"{key}: true", body, "the registered asset really turns the guard on")
                path.write_text(body.replace(f"{key}: true", f"{key}: false"), encoding="utf-8")
                with self.assertRaises(PolicyAssemblyError):
                    load_harness_assets(dataclasses.replace(base, harness_assets_dir=copied))

    def test_the_guards_cannot_be_constructed_with_a_weakened_policy(self) -> None:
        holder = SharedRun.get()
        for component, _, key in self.GUARDS:
            policy = dict(holder["assets"].policy(component).body)
            policy[key] = False
            with self.subTest(component=component):
                self._refused(component, key, policy)
                with self.assertRaises(PolicyAssemblyError):
                    if component == "verification":
                        AnswerGate(
                            verifier=AnswerVerifier.from_policy(
                                policy, holder["grant"], scenario=holder["row"].scenario
                            ),
                            evidence=RunEvidence(policy.get("evidence_fields") or []),
                            grant=holder["grant"],
                            collector=RunCollector(),
                            policy=policy,
                        )
                    else:
                        HardRulePinning(policy=policy, grant=holder["grant"])

    def test_a_narrowing_that_keeps_the_guard_on_is_still_allowed(self) -> None:
        # 收紧是允许的：只有把守卫关掉才越界。这里改的是预算与阈值，不是不变量开关。
        holder = SharedRun.get()
        policy = dict(holder["assets"].policy("context_engineering").body)
        policy["max_pin_blocks"] = 9
        assert_kernel_invariants("context_engineering", policy)


class NarrowingTest(unittest.TestCase):
    def setUp(self) -> None:
        holder = SharedRun.get()
        self.assets = holder["assets"]
        self.grant = holder["grant"]
        # A router of our own: spawning members mutates it, and the assembled run's team must stay
        # at whatever the harness left there for the other cases.
        self.team = TeamRouter(assets=self.assets, parent=self.grant)

    def test_member_inherits_the_parent_and_only_loses_scope(self) -> None:
        narrowing = narrow_grant(self.assets, self.grant, role="财务口径复核", member="m1")
        child = narrowing.grant
        self.assertTrue(set(child.scope.tools) < set(self.grant.scope.tools))
        self.assertFalse(set(child.scope.tools) - set(self.grant.scope.tools))
        self.assertTrue(set(child.scope.domains) <= set(self.grant.scope.domains))
        self.assertEqual(child.scope.tenant, self.grant.scope.tenant)
        self.assertEqual(set(narrowing.denied_tools), {"query_headcount", "resolve_org_unit"})
        self.assertEqual(child.scope_hash, narrowing.grant.scope_hash)
        self.assertTrue(child.bindings["parent_scope_hash"].startswith("sha256:"))
        self.assertEqual(
            [rule.domain for rule in child.hard_rules],
            [rule.domain for rule in child.hard_rules if rule.domain in child.scope.domains],
            "a dropped domain must drop the rules that rode on it",
        )

    def test_a_widening_request_is_rejected_rather_than_applied(self) -> None:
        narrowing = narrow_grant(
            self.assets,
            self.grant,
            role="跨域核对",
            member="m2",
            domains=[*self.grant.scope.domains, WIDE_DOMAIN],
            deny_tools=[WIDE_TOOL],
        )
        self.assertNotIn(WIDE_DOMAIN, narrowing.grant.scope.domains)
        self.assertNotIn(WIDE_TOOL, narrowing.grant.scope.tools)
        self.assertEqual(sorted(narrowing.rejected), sorted([WIDE_DOMAIN, WIDE_TOOL]))
        self.assertEqual(narrowing.describe()["widening_rejected"], list(narrowing.rejected))
        assert_no_widening(narrowing.grant, self.grant, where="probe")

    def test_fabricated_widening_raises(self) -> None:
        from agent_ontology_rsi.kernel.permissions import Scope

        for label, wider in (
            ("domain", Scope(tenant=self.grant.scope.tenant, domains=(*self.grant.scope.domains, WIDE_DOMAIN),
                             tools=self.grant.scope.tools, working_directories=self.grant.scope.working_directories,
                             mode=self.grant.scope.mode)),
            ("tool", Scope(tenant=self.grant.scope.tenant, domains=self.grant.scope.domains,
                           tools=(*self.grant.scope.tools, WIDE_TOOL),
                           working_directories=self.grant.scope.working_directories, mode=self.grant.scope.mode)),
            ("tenant", Scope(tenant="T_OTHER", domains=self.grant.scope.domains, tools=self.grant.scope.tools,
                             working_directories=self.grant.scope.working_directories,
                             mode=self.grant.scope.mode)),
        ):
            with self.subTest(wider=label), self.assertRaises(WideningAttempt):
                assert_no_widening(dataclasses.replace(self.grant, scope=wider), self.grant, where=label)

    def test_unregistered_template_is_refused(self) -> None:
        with self.assertRaises(PolicyAssemblyError):
            narrow_grant(self.assets, self.grant, role="越权角色", member="m3")

    def test_team_router_caps_members_and_tracks_the_parent_hash(self) -> None:
        self.assertEqual(len(self.team.roles), 4)
        for index in range(3):
            self.team.spawn(role="跨域核对", member=f"auto-{index}")
        self.assertEqual(self.team.summary()["member_count"], 3)
        with self.assertRaises(TeamCapacity):
            self.team.spawn(role="跨域核对", member="one-too-many")
        self.assertEqual(
            self.team.summary()["parent_scope_hash"],
            self.grant.scope_hash,
            "the team answers against the parent it was narrowed from",
        )

    def test_spawned_member_loses_the_denied_surface(self) -> None:
        narrowing = self.team.spawn(role="人力组织核对", member="hr-member")
        member = self.team.members["hr-member"]
        self.assertTrue(member.may_call("query_headcount"))
        self.assertFalse(member.may_call("query_contract_metric"))
        self.assertIn("query_contract_metric", narrowing.denied_tools)


class KernelDecisionTest(unittest.TestCase):
    def setUp(self) -> None:
        holder = SharedRun.get()
        self.grant = holder["grant"]
        self.team = TeamRouter(assets=holder["assets"], parent=self.grant)

    def test_unheld_and_denied_calls_are_refused_by_the_kernel(self) -> None:
        for tool in (WIDE_TOOL, "no_such_tool", BUNDLE_DENIED[0]):
            with self.subTest(tool=tool):
                decision = kernel_decision(self.grant, tool, {})
                self.assertEqual(str(decision.behavior).rstrip().split(".")[-1], "DENY")
                self.assertIn("scope:", decision.decision_reason)

    def test_held_tool_is_deferred_to_the_permission_engine(self) -> None:
        self.assertIsNone(kernel_decision(self.grant, self.grant.scope.tools[0], {}))

    def test_narrowed_away_tools_stay_denied_for_the_member(self) -> None:
        narrowing = self.team.spawn(role="数据质量抽样", member="dq")
        lost = narrowing.denied_tools[0]
        decision = asyncio.run(
            self.team.check("dq", type("_Tool", (), {"name": lost})(), {})
        )
        self.assertEqual(str(decision.behavior).split(".")[-1], "DENY")
        self.assertIn("收窄", decision.message)

    def test_a_member_that_was_never_spawned_is_refused(self) -> None:
        decision = asyncio.run(self.team.check("ghost", type("_Tool", (), {"name": "browse_terms"})(), {}))
        self.assertEqual(str(decision.behavior).split(".")[-1], "DENY")
        self.assertIn("未由本次运行组队", decision.message)


class CompressionRetainsCaliberTest(unittest.TestCase):
    def test_a_summary_that_dropped_the_caliber_is_pinned_back(self) -> None:
        holder = SharedRun.get()
        pinning = holder["run"].pinning
        rules = holder["grant"].hard_rules

        class _State:
            summary = "摘要：本轮已完成取数并核对读数。"

        class _Agent:
            state = _State()

        async def drive() -> str:
            async def next_handler(**_: Any) -> None:
                return None

            await pinning.on_compress_context(agent=_Agent(), input_kwargs={}, next_handler=next_handler)  # type: ignore[call-arg]
            return str(_Agent.state.summary)

        summary = asyncio.run(drive())
        self.assertIn("内核保留", summary)
        self.assertGreaterEqual(pinning.pins, 1)
        for rule in rules:
            self.assertIn(rule.rule_id, summary)

    def test_hook_is_registered_on_the_assembled_agent(self) -> None:
        run = SharedRun.get()["run"]
        self.assertTrue(
            any("HardRulePinning" == type(item).__name__ for item in getattr(run.agent, "_compress_context_middlewares", []))
        )
        self.assertTrue(any(isinstance(item, AnswerGate) for item in getattr(run.agent, "_reply_middlewares", [])))


class ReplyGateTest(unittest.TestCase):
    """The outward-text claim, tested as a stream rather than as a summary field."""

    def setUp(self) -> None:
        holder = SharedRun.get()
        self.holder = holder
        self.policy = holder["assets"].policy("verification")

    def _gate(self) -> AnswerGate:
        grant = self.holder["grant"]
        verifier = AnswerVerifier.from_policy(self.policy, grant, scenario=self.holder["row"].scenario)
        self.collector = RunCollector()
        return AnswerGate(
            verifier=verifier,
            evidence=RunEvidence(self.policy.get("evidence_fields") or []),
            grant=grant,
            collector=self.collector,
            policy=self.policy,
            record_events=True,
        )

    def _agent(self):
        class _State:
            def __init__(self) -> None:
                self.context: list[Any] = []
                self.hints: list[Any] = []

            def append_context(self, _name: str, blocks: Any) -> None:
                self.hints.append(blocks)

        class _Agent:
            state = _State()
            name = "ontology-rsi-demo"

        return _Agent()

    async def _release(self, gate: AnswerGate, agent: Any, text: str) -> tuple[list[Any], BaseException | None]:
        async def next_handler(**_: Any):
            yield TextBlockDeltaEvent(id="d1", type="TEXT_BLOCK_DELTA", reply_id="r1", block_id="b1", delta=text)
            yield ReplyEndEvent(id="e1", type="REPLY_END", session_id="s1", reply_id="r1", finished_reason="completed")

        released: list[Any] = []
        error: BaseException | None = None
        try:
            async for event in gate.on_reply(agent, {}, next_handler):  # type: ignore[arg-type]
                released.append(event)
        except BaseException as caught:  # noqa: BLE001 - the test asserts on the exception type
            error = caught
        return released, error

    def test_unverified_final_text_is_held_then_blocks_the_run(self) -> None:
        gate = self._gate()
        agent = self._agent()
        unbacked = "2026 年华东已签约合同额 9999.00 万元，共 9 份合同。"

        first, error = asyncio.run(self._release(gate, agent, unbacked))
        self.assertIsNone(error, "the first failure asks for a correction round instead of ending the run")
        self.assertEqual(first, [], "the failing text is staged and discarded, never rewritten or truncated")
        self.assertEqual(gate.account()["blocked"], 1)
        self.assertEqual(gate.account()["corrections"], 1, "the budget is spent on the round it is asked for")
        self.assertEqual(gate.account()["max_corrections"], 1)
        self.assertTrue(agent.state.hints, "the run is handed the correction hint, not the answer")

        second, error = asyncio.run(self._release(gate, agent, unbacked))
        self.assertIsInstance(error, AnswerBlocked, "with the correction budget spent the run ends as an error")
        self.assertNotIn("9999.00", "".join(getattr(event, "delta", "") for event in second))
        self.assertFalse(any(isinstance(event, ReplyEndEvent) for event in second))
        self.assertEqual(gate.account()["blocked"], 2)

    def test_blocked_answer_is_recorded_for_the_auditor(self) -> None:
        gate = self._gate()
        asyncio.run(self._release(gate, self._agent(), "合同额为 2450.00 万元。"))
        names = [name for name, _ in self.collector.events]
        self.assertIn(KernelEventName.ANSWER_BLOCKED.value, names)
        self.assertNotIn(KernelEventName.ANSWER_VERIFIED.value, names)
        verdict = gate.account()["verdicts"][0]
        self.assertFalse(verdict["passed"])
        self.assertIn(
            "evidence-grounded",
            [item["check_id"] for item in verdict["checks"] if not item["passed"]],
        )

    def test_verifier_accepts_an_answer_the_run_can_vouch_for(self) -> None:
        grant = self.holder["grant"]
        verifier = AnswerVerifier.from_policy(self.policy, grant, scenario=self.holder["row"].scenario)
        evidence = RunEvidence(self.policy.get("evidence_fields") or [])
        evidence.add_result(
            "query_contract_metric",
            "call-1",
            {"caliber": "signed", "region": "华东"},
            {"amount_wan": 2450.0, "contract_count": 3, "signed_year": 2026,
             "constraint_id": "rule:demo_signed_contracts"},
        )
        verdict = verifier.verify(
            "2026 年华东已签约合同额 2450.00 万元，共 3 份合同（口径 rule:demo_signed_contracts）。",
            evidence,
        )
        self.assertTrue(verdict.passed, [item.detail for item in verdict.failed])
        ungoverned = verifier.verify("2026 年华东已签约合同额 9999.00 万元。", RunEvidence([]))
        self.assertTrue(ungoverned.failed)
        self.assertIn("evidence-grounded", [item.check_id for item in ungoverned.failed])


if __name__ == "__main__":
    unittest.main()
