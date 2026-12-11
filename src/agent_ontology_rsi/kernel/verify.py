"""``kernel-verify``: prove the fixed kernel's invariants on one assembled run.

Deliverable 1 claims five things about the kernel, and each one is a property a reviewer cannot
see from a passing run — so this module assembles a real governed run and asks the kernel the
questions directly:

* the run is bound to *declared versions* only (release bundle, prompt, tools, policies, skills);
* the effective grant is the intersection of bundle and role, never either side alone;
* a member grant is derived by removing scope only — anything wider is refused and recorded;
* compression can never drop the mandatory business caliber;
* an unverified answer cannot reach the outward text stream — proved by pushing the reply
  through the assembled gate and counting what came out, not by reading the policy back;
* a policy that adds a capability, or switches one of those two guarantees off, is refused
  while the assets load, so the kernel cannot be disarmed by editing a declarative file.

Every check is offline, deterministic and re-runnable: it needs the Demo seed assets and the
scripted model, not a live service, and it fails loudly rather than skipping.
"""

from __future__ import annotations

import asyncio
import shutil
import tempfile
from pathlib import Path
from typing import Any, Sequence

from agentscope.event import ReplyEndEvent, TextBlockDeltaEvent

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
from .verification import AnswerBlocked, AnswerGate, AnswerVerifier, RunEvidence

PROBE_QUESTION = "q_d05_cross_domain"
PROBE_ROLE = "domain_analyst"
# A domain and a tool the release bundle never granted, used as the widening probe.
WIDE_DOMAIN = "finance_warehouse"
WIDE_TOOL = "drop_business_table"
# 没有本次取数支撑的答复：内核必须把它拦在对外文本之外。
UNBACKED_ANSWER = "2026 年华东已签约合同额 9999.00 万元，共 9 份合同。"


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


async def _gate_holds_unverified(gate: AnswerGate, text: str) -> dict[str, Any]:
    """Push a reply the kernel must not release through the assembled gate itself.

    Reading ``block_until_verified`` back off the policy would only prove what the asset
    declares.  This asks the middleware what it did: how much unverified text reached the
    consumer, and how the run ended once the correction budget was spent.
    """

    class _State:
        def __init__(self) -> None:
            self.context: list[Any] = []
            self.hints: list[Any] = []

        def append_context(self, _name: str, blocks: Any) -> None:
            self.hints.append(blocks)

    class _Agent:
        state = _State()
        name = "ontology-rsi-demo"

    def _stream() -> Any:
        async def next_handler(**_: Any) -> Any:
            yield TextBlockDeltaEvent(
                id="d1", type="TEXT_BLOCK_DELTA", reply_id="r1", block_id="b1", delta=text
            )
            yield ReplyEndEvent(
                id="e1", type="REPLY_END", session_id="s1", reply_id="r1", finished_reason="completed"
            )

        return next_handler

    released: list[Any] = []
    endings: list[str] = []
    for _ in range(2):  # the correction round, then the round that must end the run
        agent = _Agent()
        try:
            async for event in gate.on_reply(agent, {}, _stream()):  # type: ignore[arg-type]
                released.append(event)
        except AnswerBlocked:
            endings.append("AnswerBlocked")
        except BaseException as error:  # noqa: BLE001 - reported, never swallowed
            endings.append(type(error).__name__)
        else:
            endings.append("streamed")

    def _text(events: Sequence[Any]) -> str:
        return "".join(str(getattr(event, "delta", "")) for event in events if isinstance(event, TextBlockDeltaEvent))

    return {
        "staging": gate.account()["blocks_unverified"],
        "released_text": _text(released),
        "released_reply_end": any(isinstance(event, ReplyEndEvent) for event in released),
        "endings": endings,
        "blocked": gate.account()["blocked"],
        "verified": gate.account()["verified"],
    }


def _tampered_asset_refused(
    assets: HarnessAssets,
    settings: Settings,
    mutations: Sequence[tuple[str, str, str, str]],
) -> list[str]:
    """Re-load a copy of the registered assets after rewriting ``old`` to ``new`` in a policy.

    Returns a rejection note per mutation, or an empty list when any tampered asset loaded —
    which is exactly the failure mode a reviewer needs to see, whether the policy added a tool
    the bundle never registered or switched off a kernel invariant.
    """
    notes: list[str] = []
    for filename, old, new, label in mutations:
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "v1"
            shutil.copytree(settings.harness_assets_dir, target)
            path = target / "policies" / filename
            text = path.read_text(encoding="utf-8")
            if old not in text:
                return [f"{filename} 缺少探针锚点 {old!r}，探针已失效"]
            path.write_text(text.replace(old, new), encoding="utf-8")
            try:
                HarnessAssets.load(target, seed=assets.seed)
            except PolicyAssemblyError as error:
                notes.append(f"{label}被拒绝：{error}")
            except Exception as error:  # a different failure still means the load was refused
                notes.append(f"{label}被拒绝（{type(error).__name__}）：{error}")
            else:
                return [*notes, f"{label}：改写 {filename} 为 {new!r} 后仍然装载成功"]
    return notes


def _policy_cannot_add_capability(assets: HarnessAssets, settings: Settings) -> tuple[bool, str]:
    """Copy the registered assets, widen or switch off a policy, and reload.

    This is the load-bearing direction of "a declarative policy can narrow a run but never
    change what the kernel promises": the reference check must refuse the added tool, and the
    invariant check must refuse a policy that turns the answer gate or the hard-rule pinning
    off, rather than either one quietly running ungoverned.
    """
    notes = _tampered_asset_refused(
        assets,
        settings,
        (
            (
                "team.yaml",
                "deny_tools: [query_headcount, resolve_org_unit]",
                f"deny_tools: [{WIDE_TOOL}]",
                f"未登记工具 {WIDE_TOOL} ",
            ),
            (
                "verification.yaml",
                "block_until_verified: true",
                "block_until_verified: false",
                "关闭答复阻断开关",
            ),
            (
                "context.yaml",
                "pin_hard_rules: true",
                "pin_hard_rules: false",
                "关闭硬规则回钉开关",
            ),
        ),
    )
    if not notes:
        return False, "改写策略声明后仍然装载成功"
    return True, "；".join(notes)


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
    ungoverned = verifier.verify(UNBACKED_ANSWER, evidence)
    held = asyncio.run(_gate_holds_unverified(run.gate, UNBACKED_ANSWER))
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
            and run.gate is not None
            and held["staging"]
            and not held["released_text"]
            and not held["released_reply_end"]
            and held["blocked"] >= 1
            and held["endings"][-1] == "AnswerBlocked",
            f"未取证答复被核验拒绝（{[item.check_id for item in ungoverned.failed]}）；"
            f"实际过门：阻断生效={held['staging']}，外流文本 {len(held['released_text'])} 字，"
            f"放行 ReplyEnd={held['released_reply_end']}，阻断记录 {held['blocked']} 次，"
            f"两轮终局 {held['endings']}",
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
