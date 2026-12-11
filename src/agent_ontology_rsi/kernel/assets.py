"""Versioned harness assets: the one place the evolvable layer is read.

The kernel never hard-codes a prompt, a policy value or a tool description.  It
asks :class:`HarnessAssets` for the component versions bound to the release
bundle it is running, and every answer comes from a file under
``docker/harness/<version>/``.  That is what makes the layer evolvable: iteration 6
adds a new file plus a new version string in ``manifest.json`` and the kernel code
stays untouched.

Two rules are enforced here rather than in the middlewares, because they are
properties of the *assembly* and must fail before a run starts:

* a policy may only reference assets the manifest already registers — a declared
  tool, tenant, business domain or component version that is not registered is a
  widening attempt, and :class:`PolicyAssemblyError` says exactly which one;
* ``scope_delta`` must stay empty.  It exists so a reviewer can see that the
  widening surface is declared and checked, not so that anyone can use it;
* a policy may not switch a **kernel invariant** off.  ``KERNEL_INVARIANTS`` lists
  the declared keys whose whole purpose is that the kernel always runs — turning one
  off is not narrowing a permission, it removes the governance the bundle promises, so
  the asset is refused at load and again where the gate is built.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping, Sequence

import yaml

from ..runtime import HARNESS_ASSETS_VERSION, PROJECT_ROOT

DEFAULT_ASSETS_DIR = PROJECT_ROOT / "docker" / "harness" / "v1"
EXPECTED_MANIFEST_VERSION = HARNESS_ASSETS_VERSION
PROMPT_FILE = re.compile(r"^(?P<variant>[a-z0-9_]+)@(?P<version>[A-Za-z0-9_.-]+)\.md$")
_VERSION_PREFIX = re.compile(r"^(?P<prefix>[a-z-]+-v)(?P<number>\d+)$")


class PolicyAssemblyError(ValueError):
    """A declarative asset asks for something the kernel will not grant."""


# 内核不变量：component -> (策略键 -> 该键守住的承诺)。策略可以把工具、域、预算收窄，
# 但不能把固定内核本身关掉，所以这些键一旦声明就必须为真；缺失等价于为真（消费侧默认 True）。
KERNEL_INVARIANTS: dict[str, dict[str, str]] = {
    "verification": {"block_until_verified": "未核验的答复不得进入对外文本"},
    "context_engineering": {"pin_hard_rules": "压缩后的上下文必须回钉强制口径"},
}


def assert_kernel_invariants(component: str, policy: Any) -> None:
    """Refuse a policy that switches off a kernel invariant.

    Accepts either the raw policy body or a loaded :class:`PolicyDocument`, since both are what
    the kernel hands to the middleware that enforces the promise.
    """
    body = policy.body if isinstance(policy, PolicyDocument) else policy
    for key, promise in (KERNEL_INVARIANTS.get(component) or {}).items():
        if key in body and not bool(body[key]):
            raise PolicyAssemblyError(
                f"{component}.{key} 只能为真：该开关守住「{promise}」，属于固定内核不变量而非可收窄的权限配置"
            )


@dataclass(frozen=True)
class Component:
    id: str
    name: str
    kind: str
    version: str
    path: str
    seam: str
    stage: str

    def describe(self) -> dict[str, str]:
        return {
            "id": self.id,
            "name": self.name,
            "kind": self.kind,
            "version": self.version,
            "seam": self.seam,
            "stage": self.stage,
        }


@dataclass(frozen=True)
class PolicyDocument:
    component: str
    version: str
    seam: str
    scope_delta: dict[str, Any]
    body: dict[str, Any] = field(default_factory=dict)

    def get(self, key: str, default: Any = None) -> Any:
        return self.body.get(key, default)

    def names_referenced(self) -> dict[str, set[str]]:
        """Every tool / tenant / domain identifier this document mentions."""
        tools: set[str] = set()
        domains: set[str] = set()
        tenants: set[str] = set()
        for key, value in _walk(self.body):
            # A negative declaration names a tool precisely because the kernel must never
            # register it, so it is not a reference the registry has to satisfy.
            if key == "forbidden_tools":
                continue
            if key.endswith("tools") and isinstance(value, Sequence) and not isinstance(value, str):
                tools.update(str(item) for item in value)
            if key == "domains" and isinstance(value, Sequence) and not isinstance(value, str):
                domains.update(str(item) for item in value)
            if key == "tenant":
                tenants.add(str(value))
        return {"tools": tools, "domains": domains, "tenants": tenants}


def _walk(node: Any, key: str = "") -> Any:
    if isinstance(node, dict):
        for name, value in node.items():
            yield str(name), value
            yield from _walk(value, str(name))
    elif isinstance(node, (list, tuple)):
        for item in node:
            yield from _walk(item, key)


@dataclass(frozen=True)
class BundleBinding:
    """The component versions one release bundle is allowed to execute."""

    release_bundle_id: str
    harness_version: str
    tool_registry_version: str
    tenant: str
    tools: tuple[str, ...]
    domains: tuple[str, ...]
    component_versions: dict[str, str]
    record_kernel_events: bool
    prompt_variant: str
    skills: tuple[str, ...]

    def has_tool(self, name: str) -> bool:
        return name in self.tools

    def versions(self) -> dict[str, str]:
        return dict(self.component_versions)


@dataclass(frozen=True)
class HarnessAssets:
    """Manifest + policies + prompts + tool specs + skills, pinned to one version."""

    root: Path
    manifest: dict[str, Any]
    components: dict[str, Component]
    policies: dict[str, PolicyDocument]
    prompts: dict[tuple[str, str], str]
    prompt_index: dict[str, Any]
    tool_specs: dict[str, dict[str, Any]]
    skills: dict[str, Path]
    seed: dict[str, Any]

    @classmethod
    def load(
        cls,
        root: Path | str = DEFAULT_ASSETS_DIR,
        seed: Mapping[str, Any] | None = None,
        *,
        expected_version: str | None = None,
    ) -> "HarnessAssets":
        base = Path(root)
        # 迭代 6 起同一内核可装载多棵资产树（v1 基线 / v2 候选）：装载方声明它期望的版本，
        # 清单自报值对不上即拒绝，v2 目录不可能被误当成基线树装配。
        wanted = expected_version or EXPECTED_MANIFEST_VERSION
        manifest = json.loads((base / "manifest.json").read_text(encoding="utf-8"))
        declared = manifest.get("harness_assets_version")
        if declared != wanted:
            raise PolicyAssemblyError(
                f"{base / 'manifest.json'} declares {declared!r}, expected {wanted!r}"
            )
        components = {
            item["id"]: Component(**{key: item[key] for key in Component.__dataclass_fields__})
            for item in manifest.get("components", [])
        }
        expected = len(manifest.get("components", []))
        if len(components) != expected or expected < 12:
            raise PolicyAssemblyError(f"manifest registers {len(components)} components, expected {expected} (>=12)")

        policies: dict[str, PolicyDocument] = {}
        for policy_path in sorted((base / "policies").glob("*.yaml")):
            document = yaml.safe_load(policy_path.read_text(encoding="utf-8")) or {}
            component = str(document.get("component") or policy_path.stem)
            if component not in components:
                raise PolicyAssemblyError(f"{policy_path.name} declares unknown component {component!r}")
            policies[component] = PolicyDocument(
                component=component,
                version=str(document.get("version") or ""),
                seam=str(document.get("seam") or components[component].seam),
                scope_delta=dict(document.get("scope_delta") or {}),
                body={key: value for key, value in document.items() if key not in {"component", "version", "scope_delta"}},
            )
        missing = sorted(set(components) - set(policies) - {"reasoning_strategy", "tool_selection", "domain_skills"})
        if missing:
            raise PolicyAssemblyError(f"components without a policy document: {missing}")
        for component, policy in policies.items():
            if policy.scope_delta:
                raise PolicyAssemblyError(
                    f"{component}@{policy.version} declares a non-empty scope_delta: {sorted(policy.scope_delta)}"
                )
            if policy.version != components[component].version:
                raise PolicyAssemblyError(
                    f"{component}: manifest binds {components[component].version} but the document says {policy.version}"
                )
            assert_kernel_invariants(component, policy.body)

        prompts = _load_prompts(base / "prompts" / "reasoning")
        prompt_index = yaml.safe_load((base / "prompts" / "index.yaml").read_text(encoding="utf-8")) or {}
        for variant, version in (prompt_index.get("variants") or {}).items():
            if (variant, version) not in prompts:
                raise PolicyAssemblyError(f"prompt variant {variant!r}@{version!r} has no file")

        tool_specs: dict[str, dict[str, Any]] = {}
        for spec_path in sorted((base / "tool_specs").glob("*.yaml")):
            document = yaml.safe_load(spec_path.read_text(encoding="utf-8")) or {}
            for name, spec in (document.get("tools") or {}).items():
                tool_specs[str(name)] = {**spec, "group": document.get("group"), "version": document.get("version")}

        skills_dir = base / "workspace" / "skills"
        skills = {path.parent.name: path.parent for path in sorted(skills_dir.glob("*/SKILL.md"))}
        for directory in skills.values():
            _check_skill_version(directory / "SKILL.md", components["domain_skills"].version)

        assets = cls(
            root=base,
            manifest=manifest,
            components=components,
            policies=policies,
            prompts=prompts,
            prompt_index=prompt_index,
            tool_specs=tool_specs,
            skills=skills,
            seed=dict(seed or {}),
        )
        assets._check_references()
        return assets

    def _check_references(self) -> None:
        """Reject any asset that names a tool, tenant or domain the kernel does not register."""
        registered_tools = {name for names in self.manifest["tool_registry"].values() for name in names}
        domains = set(self.manifest["domains"])
        tenants = set(self.manifest["tenants"])
        for skill, path in self.skills.items():
            if skill not in {item for binding in self.domains().values() for item in binding["skills"]}:
                raise PolicyAssemblyError(f"skill directory {path} is not registered by any domain")
        for component, policy in self.policies.items():
            referenced = policy.names_referenced()
            unknown_tools = sorted(referenced["tools"] - registered_tools)
            if unknown_tools:
                raise PolicyAssemblyError(f"{component} references unregistered tools {unknown_tools}")
            unknown_domains = sorted(referenced["domains"] - domains)
            if unknown_domains:
                raise PolicyAssemblyError(f"{component} references unregistered domains {unknown_domains}")
            unknown_tenants = sorted(referenced["tenants"] - tenants)
            if unknown_tenants:
                raise PolicyAssemblyError(f"{component} references unregistered tenants {unknown_tenants}")

    def domains(self) -> dict[str, Any]:
        return self.manifest["domains"]

    def binding(self, release_bundle_id: str, *, anchors: Mapping[str, Any], scenario: str) -> BundleBinding:
        """Resolve the component set one run executes, from the bundle alone.

        ``anchors`` carries the ``enterprise.*`` values the question is bound to; a
        mismatch against the manifest is a version error, never a silent default.
        """
        bindings = self.manifest["bundle_bindings"]
        entry = bindings.get(release_bundle_id) or bindings["R_demo"]
        harness_version = str(anchors.get("harness_version") or entry["harness_version"])
        registry = str(anchors.get("tool_registry_version") or entry["tool_registry_version"])
        if harness_version != entry["harness_version"]:
            raise PolicyAssemblyError(
                f"bundle {release_bundle_id} carries harness {harness_version}, manifest binds {entry['harness_version']}"
            )
        if registry not in self.manifest["tool_registry"]:
            raise PolicyAssemblyError(f"unknown tool_registry_version {registry!r} for bundle {release_bundle_id}")

        names = tuple(self.manifest["tool_registry"][registry])
        component_versions = self._component_versions(entry)
        routing = self.policies["intent_routing"]
        variant = str((routing.get("variants") or {}).get(scenario) or routing.get("variants", {}).get("default", "base"))
        declared_domains = sorted({
            domain for domain, spec in self.domains().items() if set(spec["tools"]) & set(names)
        })
        return BundleBinding(
            release_bundle_id=release_bundle_id,
            harness_version=harness_version,
            tool_registry_version=registry,
            tenant=str(self.seed.get("default_tenant") or next(iter(self.manifest["tenants"]))),
            tools=names,
            domains=tuple(declared_domains),
            component_versions=component_versions,
            record_kernel_events=bool((entry.get("observability") or {}).get("record_kernel_events")),
            prompt_variant=variant,
            skills=tuple(self._scenario_skills(scenario, declared_domains)),
        )

    def _component_versions(self, entry: Mapping[str, Any]) -> dict[str, str]:
        declared = entry.get("components")
        if declared == "default" or declared is None:
            return {component: item.version for component, item in self.components.items()}
        unknown = sorted(set(declared) - set(self.components))
        if unknown:
            raise PolicyAssemblyError(f"bundle binds unregistered components {unknown}")
        mismatched = {
            component: version
            for component, version in declared.items()
            if self.components[component].version != version
        }
        if mismatched:
            raise PolicyAssemblyError(
                f"bundle binds component versions the asset set does not carry: {sorted(mismatched.items())}"
            )
        return dict(declared)

    def _scenario_skills(self, scenario: str, domains: Sequence[str]) -> list[str]:
        routing = self.policies["intent_routing"]
        wanted = (routing.get("skills_by_scenario") or {}).get(scenario)
        if wanted is None:
            wanted = sorted({skill for domain in domains for skill in self.domains()[domain]["skills"]})
        unknown = sorted(set(map(str, wanted)) - set(self.skills))
        if unknown:
            raise PolicyAssemblyError(f"routing selects unregistered skills {unknown}")
        return list(map(str, wanted))

    def prompt(self, variant: str, version: str | None = None) -> str:
        resolved = version or str((self.prompt_index.get("variants") or {}).get(variant) or "")
        try:
            return self.prompts[(variant, resolved)]
        except KeyError as error:
            raise PolicyAssemblyError(f"no prompt for variant {variant!r}@{resolved!r}") from error

    def policy(self, component: str) -> PolicyDocument:
        try:
            return self.policies[component]
        except KeyError as error:
            raise PolicyAssemblyError(f"component {component!r} has no policy document") from error

    def version_bump(self, component: str) -> str:
        """The next registered version of one component, for the offline loop's anchor."""
        anchors = self.manifest.get("next_version_anchors") or {}
        declared = str(anchors.get(component) or "")
        match = _VERSION_PREFIX.match(declared)
        if not match:
            raise PolicyAssemblyError(f"no next-version anchor for component {component!r}")
        current = self.components[component].version
        current_match = _VERSION_PREFIX.match(current)
        if not current_match or current_match.group("prefix") != match.group("prefix"):
            raise PolicyAssemblyError(f"next anchor {declared!r} does not continue {current!r} for {component!r}")
        if int(match.group("number")) <= int(current_match.group("number")):
            raise PolicyAssemblyError(f"next anchor {declared!r} is not newer than {current!r}")
        return declared


def _load_prompts(directory: Path) -> dict[tuple[str, str], str]:
    prompts: dict[tuple[str, str], str] = {}
    for path in sorted(directory.glob("*.md")):
        match = PROMPT_FILE.match(path.name)
        if match is None:
            raise PolicyAssemblyError(f"{path.name} must be named <variant>@<version>.md")
        text = path.read_text(encoding="utf-8")
        declared = _front_version(text)
        if declared != match.group("version"):
            raise PolicyAssemblyError(f"{path.name} declares version {declared!r}, filename says {match.group('version')!r}")
        prompts[(match.group("variant"), declared)] = text
    return prompts


def _front_version(text: str) -> str:
    first, _, _ = text.partition("\n")
    key, _, value = first.partition(":")
    if key.strip() != "version":
        raise PolicyAssemblyError("prompt file must start with a `version:` line")
    return value.strip()


def _check_skill_version(path: Path, expected: str) -> None:
    text = path.read_text(encoding="utf-8")
    match = re.search(r"^version:\s*(\S+)\s*$", text, re.M)
    found = match.group(1) if match else None
    if found != expected:
        raise PolicyAssemblyError(f"{path} declares skill version {found!r}, manifest binds {expected!r}")


def bump(name: str) -> str:
    """`retrieval-v1` -> `retrieval-v2`; used by the anchors the offline loop proposes."""
    match = _VERSION_PREFIX.match(name)
    if match is None:
        raise ValueError(f"cannot derive a next version from {name!r}")
    return f"{match.group('prefix')}{int(match.group('number')) + 1}"
