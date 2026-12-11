"""The one place a Demo run is assembled: versioned assets in, governed agent out.

:func:`build_governed_run` is the whole fixed kernel seen from outside.  It takes the
release bundle the question is bound to and the verified identity that asked for it,
resolves the authority the run executes under, and hands AgentScope an
:class:`~agentscope.agent.Agent` whose seams are all bound to a registered component
version:

* ``system_prompt`` — the bundle's prompt variant, extended per run by
  :class:`~agent_ontology_rsi.kernel.middlewares.PromptAssembly`;
* ``toolkit`` — tools registered from *release bundle ∩ identity role*, plus the domain
  skills the routing policy selected for the scenario;
* ``state.permission_context`` — the grant's allow/deny rules, the only authority a call
  is checked against;
* ``offloader`` — the workspace that receives compressed context.  Its builtin file and
  shell tools are deliberately **not** registered: the tool registry is the tool source;
* ``context_config`` / ``react_config`` — the budgets the recovery policy declares;
* ``middlewares`` — the fixed order, with :class:`AnswerGate` last so it sits innermost
  and nothing it has not verified can reach the stream.

Every value a policy could widen is intersected here rather than trusted there, which is
why the middlewares can stay thin: by the time an agent exists, the widening surface is
already closed.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping

from agentscope.agent import Agent, ContextConfig, ReActConfig
from agentscope.middleware import TracingMiddleware
from agentscope.skill import LocalSkillLoader
from agentscope.state import AgentState
from agentscope.tool import Toolkit
from agentscope.workspace import LocalWorkspace

from ..demo_model import ScriptedChatModel
from ..identity import OPERATOR, Identity
from ..runtime import Settings
from ..script import DemoScript
from ..store import QuestionRow, RuntimeData
from ..tools import DemoTools, RunCollector
from .assets import BundleBinding, HarnessAssets
from .middlewares import (
    HardRulePinning,
    RuleComplianceMiddleware,
    policy_middlewares,
)
from .permissions import Grant, permission_context, resolve_grant
from .team import TeamRouter
from .verification import AnswerGate, AnswerVerifier, RunEvidence

AGENT_NAME = "ontology-rsi-demo"
MODEL_MODE = "scripted-demo"
# The identity a run falls back to when its caller is the CLI rather than an HTTP request
# holding a verified token: the Demo operator, never a wider role.
DEFAULT_RUN_IDENTITY = Identity(subject="cli-operator", label="经营分析员（CLI）", role=OPERATOR)


@dataclass
class GovernedRun:
    """A run's agent plus the authority it was assembled under."""

    agent: Agent
    workspace: LocalWorkspace
    binding: BundleBinding
    grant: Grant
    evidence: RunEvidence
    team: TeamRouter
    gate: AnswerGate
    pinning: HardRulePinning

    def describe(self) -> dict[str, Any]:
        return {
            "agent": self.agent.name,
            "binding": {
                "release_bundle_id": self.binding.release_bundle_id,
                "harness_version": self.binding.harness_version,
                "tool_registry_version": self.binding.tool_registry_version,
                "tenant": self.binding.tenant,
                "prompt_variant": self.binding.prompt_variant,
                "skills": list(self.binding.skills),
                "components": self.binding.versions(),
            },
            "grant": self.grant.describe(),
            "team": self.team.summary(),
            "readings": len(self.evidence.readings),
        }

    def account(self) -> dict[str, Any]:
        """The kernel's own account of the run, for the offline verifier and the CLI."""
        return {
            **self.describe(),
            "verification": self.gate.account(),
            "compression": {"pins": self.pinning.pins, "enabled": self.pinning.enabled},
        }


def build_governed_run(
    *,
    settings: Settings,
    assets: HarnessAssets,
    store: RuntimeData,
    row: QuestionRow,
    script: DemoScript,
    collector: RunCollector,
    envelope: Mapping[str, Any],
    identity: Identity | None = None,
) -> GovernedRun:
    """Assemble the agent for one run, binding every seam to a registered version."""
    caller = identity or DEFAULT_RUN_IDENTITY
    anchors = {str(key).removeprefix("enterprise."): value for key, value in envelope.items()}
    binding = assets.binding(row.bundle_id, anchors=anchors, scenario=row.scenario)
    grant = resolve_grant(
        assets,
        binding,
        role=caller.role,
        subject=caller.subject,
        role_scopes=assets.seed.get("role_scopes") or [],
        workspace_dir=str(settings.workspace_dir),
    )
    verification = assets.policy("verification").body
    evidence = RunEvidence(verification.get("evidence_fields") or [])
    team = TeamRouter(
        assets=assets,
        parent=grant,
        collector=collector,
        record_events=binding.record_kernel_events,
    )
    workspace = LocalWorkspace(
        workdir=str(settings.workspace_dir),
        skill_paths=[str(assets.skills[name]) for name in binding.skills],
    )
    toolkit = Toolkit(
        tools=DemoTools(
            data=store,
            collector=collector,
            script=script,
            grant=grant,
            team=team,
            specs=assets.tool_specs,
        ).build(),
        # One loader per routed skill directory: the routing policy decides which domain
        # skills a scenario sees, and a skill directory the manifest never registered
        # cannot be named here (assets.load already rejected it).
        skills_or_loaders=[LocalSkillLoader(str(assets.skills[name])) for name in binding.skills],
    )
    context = assets.policy("context_engineering")
    recovery = assets.policy("runtime_control")
    policies = policy_middlewares(
        assets=assets,
        binding=binding,
        grant=grant,
        evidence=evidence,
        skills=binding.skills,
    )
    gate = AnswerGate(
        verifier=AnswerVerifier.from_policy(verification, grant, scenario=row.scenario),
        evidence=evidence,
        grant=grant,
        collector=collector,
        policy=verification,
        record_events=binding.record_kernel_events,
    )
    agent = Agent(
        name=AGENT_NAME,
        system_prompt=assets.prompt(binding.prompt_variant),
        model=ScriptedChatModel(
            script,
            pacing_ms=settings.frame_pacing_ms,
            meta=anchors,
        ),
        toolkit=toolkit,
        state=_run_state(grant, str(anchors.get("trace_id") or "")),
        offloader=workspace,
        context_config=ContextConfig(
            trigger_ratio=float(context.get("trigger_ratio") or 0.8),
            reserve_ratio=float(context.get("reserve_ratio") or 0.1),
        ),
        react_config=ReActConfig(max_iters=int(recovery.get("max_iters") or 12)),
        # The gate comes last on purpose: AgentScope treats the first middleware of the
        # list as the outermost one, so an appended ``on_reply`` wrapper is the innermost
        # and can hold a reply back before anything reaches the consumer.
        middlewares=[
            TracingMiddleware(),
            RuleComplianceMiddleware(collector, evidence),
            *policies,
            gate,
        ],
    )
    return GovernedRun(
        agent=agent,
        workspace=workspace,
        binding=binding,
        grant=grant,
        evidence=evidence,
        team=team,
        gate=gate,
        pinning=next(item for item in policies if isinstance(item, HardRulePinning)),
    )


def _run_state(grant: Grant, trace_id: str) -> AgentState:
    """The run's state: the grant's permission context is the only authority in it."""
    fields: dict[str, Any] = {"permission_context": permission_context(grant)}
    if trace_id:
        fields["session_id"] = trace_id
    return AgentState(**fields)
