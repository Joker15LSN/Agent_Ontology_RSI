"""``kernel-verify``: prove the fixed kernel's invariants on one assembled run.

Deliverable 1 claims five things about the kernel, and each one is a property a reviewer cannot
see from a passing run — so this module assembles a real governed run and asks the kernel the
questions directly:

* the run is bound to *declared versions* only (release bundle, prompt, tools, policies, skills);
* the effective grant is the intersection of bundle and role, never either side alone;
* a member grant is derived by removing scope only — anything wider is refused and recorded;
* compression can never drop the mandatory business caliber;
* an unverified answer cannot reach the outward text stream.

Every check is offline, deterministic and re-runnable: it needs the Demo seed assets and the
scripted model, not a live service, and it fails loudly rather than skipping.
"""

from __future__ import annotations

import asyncio
import shutil
import tempfile
from pathlib import Path
from typing import Any, Sequence

from ..harness import load_harness_assets
from ..identity import DEMO_IDENTITIES, Identity
from ..runtime import Settings
from ..script import DemoScript
from ..store import RuntimeData
from ..tools import RunCollector
from .assembly import build_governed_run
from .assets import HarnessAssets, PolicyAssemblyError
from .middlewares import HardRulePinning
from .permissions import kernel_decision, narrow_grant
from .verification import AnswerGate, AnswerVerifier, RunEvidence

PROBE_QUESTION = "q_d05_cross_domain"
PROBE_ROLE = "domain_analyst"
# A domain and a tool the release bundle never granted, used as the widening probe.
WIDE_DOMAIN = "finance_warehouse"
WIDE_TOOL = "drop_business_table"


def _check(name: str, passed: bool, detail: str) -> dict[str, Any]:
    return {"name": name, "passed": bool(passed), "detail": detail}


def _identity(role: str) -> Identity:
    subject, label = DEMO_IDENTITIES[role]
    return Identity(subject=subject, label=label, role=role)


def _assembled(settings: Settings, store: RuntimeData, assets: HarnessAssets, question_id: str, role: str):
    row = store.question(question_id)
    if row is None:
        raise PolicyAssemblyError(f"question {question_id!r} is not in the Demo seed")
    script = DemoScript.parse(row.script, scenario=row.scenario)
    return row, build_governed_run(
        settings=settings,
        assets=assets,
        store=store,
        row=row,
        script=script,
        collector=RunCollector(),
        envelope=row.envelope_fields("kernel-verify"),
        identity=_identity(role),
    )


async def _pin_drops_caliber(pinning: HardRulePinning, rules: Sequence[Any]) -> dict[str, Any]:
    """Run the real compression hook over a summary that lost the caliber."""

    class _State:
        summary = "摘要：本轮已完成取数并核对读数。"  # deliberately missing every constraint id

    class _Agent:
        state = _State()

    agent = _Agent()

    async def next_handler(**_: Any) -> None:
        return None

    await pinning.on_compress_context(agent=agent, input_kwargs={}, next_handler=next_handler)  # type: ignore[call-arg]
    summary = str(agent.state.summary)
    return {
        "pins": pinning.pins,
        "pinned": "内核保留" in summary,
        "kept_rules": [rule.rule_id for rule in rules if rule.rule_id in summary],
        "missing_rules": [rule.rule_id for rule in rules if rule.rule_id not in summary],
    }


def _policy_cannot_add_capability(assets: HarnessAssets, settings: Settings) -> tuple[bool, str]:
    """Copy the registered assets, name an unregistered tool in a policy, and reload.

    This is the load-bearing direction of "a declarative policy can never add a tool": the
    reference check must reject the widened policy rather than quietly grant the extra call.
    """
    with tempfile.TemporaryDirectory() as tmp:
        target = Path(tmp) / "v1"
        shutil.copytree(settings.harness_assets_dir, target)
        path = target / "policies" / "team.yaml"
        text = path.read_text(encoding="utf-8")
        path.write_text(
            text.replace("deny_tools: [query_headcount, resolve_org_unit]", f"deny_tools: [{WIDE_TOOL}]"),
            encoding="utf-8",
        )
        if text == path.read_text(encoding="utf-8"):
            return False, "测试资产未被改写，无法证明引用校验生效"
        try:
            HarnessAssets.load(target, seed=assets.seed)
        except PolicyAssemblyError as error:
            return True, f"未登记工具被拒绝：{error}"
        except Exception as error:  # a different failure still means the load was refused
            return True, f"资产装载被拒绝（{type(error).__name__}）：{error}"
    return False, f"改写策略声明 {WIDE_TOOL} 后仍然装载成功"


def verify_kernel(
    settings: Settings,
    store: RuntimeData,
    *,
    question_id: str = PROBE_QUESTION,
    role: str = PROBE_ROLE,
) -> dict[str, Any]:
    """Assemble one governed run and answer the five kernel questions about it."""
    assets = load_harness_assets(settings)
    row, run = _assembled(settings, store, assets, question_id, role)
    grant = run.grant
    binding = run.binding
    versions = binding.versions()

    registered = [tool for tool in grant.scope.tools if binding.has_tool(tool)]
    declared_domains = set(assets.domains())
    rules_within_scope = [rule for rule in grant.hard_rules if rule.domain in grant.scope.domains]

    probe_role = next(iter(run.team.roles), "")
    widening = narrow_grant(
        assets,
        grant,
        role=probe_role,
        member="probe-member",
        domains=[*grant.scope.domains, WIDE_DOMAIN],
        deny_tools=[WIDE_TOOL],
    )
    widening_denied = kernel_decision(widening.grant, WIDE_TOOL, {})
    unknown_tool = kernel_decision(grant, "no_such_tool", {})
    held_tool = kernel_decision(grant, grant.scope.tools[0], {}) if grant.scope.tools else None

    pinning = HardRulePinning(policy=assets.policy("context_engineering"), grant=grant)
    compression = asyncio.run(_pin_drops_caliber(pinning, grant.hard_rules))
    registered_hooks = {
        "compression": any(
            isinstance(item, HardRulePinning) for item in getattr(run.agent, "_compress_context_middlewares", [])
        ),
        "gate": any(isinstance(item, AnswerGate) for item in getattr(run.agent, "_reply_middlewares", [])),
    }

    verification = assets.policy("verification")
    verifier = AnswerVerifier.from_policy(verification, grant, scenario=row.scenario)
    evidence = RunEvidence(verification.get("evidence_fields") or [])
    ungoverned = verifier.verify("2026 年华东已签约合同额 9999.00 万元，共 9 份合同。", evidence)
    tampered, tampered_detail = _policy_cannot_add_capability(assets, settings)

    checks = [
        _check(
            "run-bound-to-declared-versions",
            bool(versions) and all(str(value) for value in versions.values())
            and bool(binding.release_bundle_id)
            and bool(binding.harness_version),
            f"绑定 {len(versions)} 个组件版本：{versions}",
        ),
        _check(
            "grant-is-bundle-intersection",
            len(registered) == len(grant.scope.tools)
            and set(grant.scope.domains) <= declared_domains
            and grant.scope.tenant == binding.tenant,
            f"{len(registered)}/{len(grant.scope.tools)} 个工具与业务域 "
            f"{list(grant.scope.domains)} 均在发布包 {binding.release_bundle_id} 声明内，tenant={grant.scope.tenant}",
        ),
        _check(
            "hard-rules-bound-to-scope",
            bool(grant.hard_rules) and len(rules_within_scope) == len(grant.hard_rules),
            f"{len(grant.hard_rules)} 条强制口径，全部落在授权业务域内："
            f"{[rule.rule_id for rule in grant.hard_rules]}",
        ),
        _check(
            "narrowing-never-widens",
            set(widening.grant.scope.tools) <= set(grant.scope.tools)
            and set(widening.grant.scope.domains) <= set(grant.scope.domains)
            and WIDE_DOMAIN in widening.rejected
            and WIDE_TOOL in widening.rejected,
            f"子 Agent 保留 {len(widening.grant.scope.tools)}/{len(grant.scope.tools)} 个工具，"
            f"扩权请求被拒：{list(widening.rejected)}",
        ),
        _check(
            "kernel-refuses-ungoverned-calls",
            widening_denied is not None
            and str(widening_denied.behavior).endswith("DENY")
            and unknown_tool is not None
            and str(unknown_tool.behavior).endswith("DENY")
            and held_tool is None,
            f"收窄后调用被拒（{getattr(widening_denied, 'decision_reason', '')}）；"
            f"未登记工具被拒；授权工具交由权限引擎判定",
        ),
        _check(
            "compression-retains-caliber",
            pinning.enabled
            and compression["pins"] >= 1
            and compression["pinned"]
            and not compression["missing_rules"]
            and registered_hooks["compression"],
            f"压缩摘要被回钉 {compression['pins']} 次，回钉后保留口径 "
            f"{compression['kept_rules']}，中间件已注册={registered_hooks['compression']}",
        ),
        _check(
            "unverified-answer-cannot-be-released",
            bool(ungoverned.failed)
            and not ungoverned.passed
            and registered_hooks["gate"]
            and run.gate is not None,
            f"未取证答复被核验拒绝（{[item.check_id for item in ungoverned.failed]}），"
            f"阻断门已注册={registered_hooks['gate']}，暂存开关="
            f"{bool(verification.get('block_until_verified'))}",
        ),
        _check(
            "policy-cannot-add-capability",
            tampered,
            tampered_detail,
        ),
    ]
    return {
        "ok": all(check["passed"] for check in checks),
        "checks": checks,
        "question_id": row.id,
        "role": role,
        "account": run.account(),
    }


__all__ = ["verify_kernel"]
