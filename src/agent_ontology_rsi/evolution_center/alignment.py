"""§3.3 步骤一：Reference Trajectory Alignment——定位最早发生语义偏离的步点。

只看最终答案对/错无法定位 15 步执行轨迹中究竟哪一步出错。本模块把一次运行的真实
事件序列（`enterprise.*` 锚点齐全、已入库的轨迹）与题目绑定的参考轨迹 τ* 沿执行
阶段（Routing → Retrieval → Plan → Tool Calls → Verification）做语义对齐，输出
**最早偏离步点**、期望/实际的语义载荷，以及责任组件——责任组件直接取自发布包清单
里该阶段对应的可进化组件 ID，为步骤二的 ACE Delta 指明补丁目标。

阶段划分复用内核已持久化的语义事件名，不新增轨迹结构：`STAGE_OF_EVENT` 是全链
唯一的映射处，τ* 也只声明"每个阶段期望哪些事件、载荷里必须出现哪些键值"。
"""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from ..contracts import KernelEventName, SemanticEventName

# §3.3 的执行阶段顺序。事件→阶段的映射只写这一份：参考轨迹与对齐算法共用。
STAGES = ("routing", "retrieval", "plan", "tool_calls", "verification")
STAGE_SEQUENCE_INDEX = {stage: index for index, stage in enumerate(STAGES)}

# 阶段 → 责任组件（manifest.json 的组件 ID）。最早偏离落在哪个阶段，补丁就打哪个组件。
STAGE_COMPONENTS = {
    "routing": "intent_routing",
    "retrieval": "ontology_retrieval",
    "plan": "planning",
    "tool_calls": "tool_selection",
    "verification": "verification",
}

STAGE_OF_EVENT: dict[str, str] = {
    SemanticEventName.ONTOLOGY_BROWSE.value: "retrieval",
    SemanticEventName.ONTOLOGY_RESOLVE.value: "retrieval",
    SemanticEventName.PLAN_CREATED.value: "plan",
    SemanticEventName.PLAN_REVISED.value: "plan",
    SemanticEventName.TEAM_SPAWNED.value: "plan",
    SemanticEventName.ONTOLOGY_RULE_APPLIED.value: "tool_calls",
    SemanticEventName.TOOL_RETRY.value: "tool_calls",
    SemanticEventName.RULE_VIOLATION.value: "verification",
    KernelEventName.PERMISSION_NARROWED.value: "routing",
    KernelEventName.ANSWER_BLOCKED.value: "verification",
    KernelEventName.ANSWER_VERIFIED.value: "verification",
}


def stage_of_event(name: str) -> str | None:
    return STAGE_OF_EVENT.get(name)


def trajectory_stages(events: Sequence[Mapping[str, Any]]) -> list[tuple[int, str, str, dict[str, Any]]]:
    """(步点序号, 阶段, 事件名, 载荷)——未被阶段化的事件不进入对齐视野。"""
    steps: list[tuple[int, str, str, dict[str, Any]]] = []
    for index, event in enumerate(events):
        name = str(event.get("name") or "")
        stage = str(event.get("stage_hint") or "") or stage_of_event(name)
        if stage is None or stage not in STAGE_SEQUENCE_INDEX:
            continue
        steps.append((index, stage, name, dict(event.get("payload") or {})))
    return steps


def _payload_matches(expected: Mapping[str, Any], payload: Mapping[str, Any]) -> bool:
    """参考步点的载荷断言：声明的键必须存在且相等（列表按包含断言）。"""
    for key, want in expected.items():
        got = payload.get(key)
        if got is None:
            return False
        if isinstance(want, list):
            if not isinstance(got, list) or not all(item in got for item in want):
                return False
        elif got != want:
            return False
    return True


def align_trajectory(
    candidate_id: str,
    question_id: str,
    trace_id: str,
    events: Sequence[Mapping[str, Any]],
    reference: Mapping[str, Any],
    *,
    seed: int | None = None,
) -> dict[str, Any]:
    """τ 与 τ* 的语义对齐 Diff，返回最早偏离步点的诊断行（无偏离则 diverged=False）。

    判定顺序按阶段推进：τ* 声明的阶段必须依次出现；在某阶段内先核对期望事件与载荷，
    再核对是否混入了更晚阶段的破坏性事件（如强制口径下不应出现的 rule_violation）。
    最早不满足处即偏离步点——后面的偏差不再记录，避免把一次根因摊成多个假问题。
    """
    steps = trajectory_stages(events)
    expectations = list(reference.get("stages") or [])
    step_index = 0
    diverged: dict[str, Any] | None = None
    matched: list[str] = []

    for stage_spec in expectations:
        stage = str(stage_spec.get("stage") or "")
        if stage not in STAGE_SEQUENCE_INDEX:
            continue
        for expect in stage_spec.get("expects") or []:
            want_event = str(expect.get("event") or "")
            want_payload = dict(expect.get("payload_contains") or {})
            found = None
            cursor = step_index
            while cursor < len(steps):
                index, step_stage, name, payload = steps[cursor]
                cursor += 1
                if step_stage != stage:
                    continue
                if name == want_event and _payload_matches(want_payload, payload):
                    found = index
                    break
            if found is None:
                observed = [
                    {"step": index, "event": name}
                    for index, step_stage, name, _ in steps
                    if step_stage == stage and index >= step_index
                ]
                diverged = {
                    "stage": stage,
                    "step_index": min((row["step"] for row in observed), default=len(steps)),
                    "expected": {"event": want_event, "payload_contains": want_payload},
                    "observed": observed or {"missing_stage": stage, "steps_after": len(steps) - step_index},
                }
                break
            step_index = max(step_index, found)
            matched.append(f"{stage}:{want_event}@{found}")
        if diverged:
            break
        # 阶段收尾后的负向断言：`forbids` 声明本阶段（含）之后不得出现的事件。
        for forbid in stage_spec.get("forbids") or []:
            want_event = str(forbid.get("event") or "")
            hit = next((row for row in steps if row[2] == want_event and row[0] >= step_index), None)
            if hit is not None:
                diverged = {
                    "stage": stage,
                    "step_index": hit[0],
                    "expected": {"forbids": want_event},
                    "observed": {"step": hit[0], "event": want_event, "payload": hit[3]},
                }
                break
        if diverged:
            break

    if diverged is None:
        return {
            "id": f"align_{candidate_id}_{question_id}_clean" if seed is None else f"align_{candidate_id}_{question_id}_seed{seed}",
            "candidate_id": candidate_id,
            "question_id": question_id,
            "trace_id": trace_id,
            "stage": None,
            "step_index": None,
            "expected": {"stages": [str(row.get("stage")) for row in expectations]},
            "observed": {"matched": matched},
            "responsible_component": None,
            "diverged": False,
        }
    stage = diverged["stage"]
    return {
        "id": f"align_{candidate_id}_{question_id}_dev" if seed is None else f"align_{candidate_id}_{question_id}_seed{seed}_dev",
        "candidate_id": candidate_id,
        "question_id": question_id,
        "trace_id": trace_id,
        "stage": stage,
        "step_index": int(diverged["step_index"]),
        "expected": diverged["expected"],
        "observed": diverged["observed"],
        "responsible_component": STAGE_COMPONENTS[stage],
        "diverged": True,
    }


__all__ = [
    "STAGES",
    "STAGE_COMPONENTS",
    "STAGE_OF_EVENT",
    "align_trajectory",
    "stage_of_event",
    "trajectory_stages",
]
