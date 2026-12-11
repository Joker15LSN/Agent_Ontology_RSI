"""L4 端到端评估的真实执行体：一条完整 Agent 任务链（browse → resolve → 作答）。

与在线 Demo 同一条 AgentScope 链路（``Agent`` + ``reply_stream`` + FunctionTool），
只是模型换成确定性的治理任务策略模型：先 ``browse_terms`` 拿候选概念，再把**真实
工具结果**里的 id 交给 ``resolve_semantics``，最后用 resolve 返回作答。父/候选两侧
共用同一任务集、同一 harness/模型/快照/seed，逐任务留下可回溯的 trace 锚点；任务
是否通过由执行完整性 + 期望覆盖共同裁决，而不是只看检索召回（召回归 L3）。
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from dataclasses import dataclass
from typing import Any, AsyncGenerator

from agentscope.agent import Agent
from agentscope.formatter import OpenAIChatFormatter
from agentscope.message import Msg, TextBlock, ToolCallBlock, UserMsg
from agentscope.model import ChatModelBase, ChatResponse, ChatUsage
from agentscope.tool import FunctionTool, Toolkit, ToolChunk

from ..contracts import SemanticEventName
from ..demo_model import (
    DemoCredential,
    _answered_call_ids,
    _tool_results,
    estimate_tokens,
)
from ..ontology.contracts import ResolveRequest
from ..tools import READ_ONLY_PERMISSION, RunCollector, _json_response

L4_BROWSE_LIMIT = 5
L4_RESOLVE_DEPTH = 2
L4_SYSTEM_PROMPT = """你是治理评估专用的最小任务代理（Demo）。
严格按顺序完成一次本体驱动问答：先调用 browse_terms 浏览问题关键词，
再把浏览结果返回的概念标识原样交给 resolve_semantics 解析，
最后只用工具返回的标识作答，不要臆测。"""


class GovernanceTaskModel(ChatModelBase):
    """确定性策略模型：browse → resolve(真实结果) → 作答，全部轮次由脚本化规则给出。"""

    def __init__(self, query: str, *, seed: int) -> None:
        super().__init__(
            credential=DemoCredential(),
            model="demo-scripted:governance-l4-v1",
            parameters=ChatModelBase.Parameters(),
            stream=True,
            max_retries=0,
        )
        self.query = query
        self.seed = seed
        self.formatter = OpenAIChatFormatter()

    async def _call_api(
        self,
        model_name: str,
        messages: list[Msg],
        tools: list[dict] | None = None,
        tool_choice: Any = None,
        **kwargs: Any,
    ) -> ChatResponse | AsyncGenerator[ChatResponse, None]:
        answered = _answered_call_ids(messages)
        if "l4-browse" not in answered:
            return self._tool_round(ToolCallBlock(
                id="l4-browse",
                name="browse_terms",
                input=json.dumps({"query": self.query}, ensure_ascii=False, sort_keys=True),
            ))
        results = _tool_results(messages)
        if "l4-resolve" not in answered:
            browse = results.get("l4-browse") or {}
            concept_ids = [str(item) for item in (browse.get("returned_ids") or [])][:L4_BROWSE_LIMIT]
            return self._tool_round(ToolCallBlock(
                id="l4-resolve",
                name="resolve_semantics",
                input=json.dumps({"concept_ids": concept_ids}, ensure_ascii=False, sort_keys=True),
            ))
        browse = results.get("l4-browse") or {}
        resolve = results.get("l4-resolve") or {}
        text = "L4 任务执行完成：" + "；".join([
            f"浏览命中 {','.join(browse.get('returned_ids') or []) or '无'}",
            f"解析术语 {','.join(resolve.get('returned_terms') or []) or '无'}",
            f"解析约束 {','.join(resolve.get('returned_constraints') or []) or '无'}",
        ]) + "。"
        return self._answer_round(text)

    async def _tool_round(self, call: ToolCallBlock) -> AsyncGenerator[ChatResponse, None]:
        yield ChatResponse(content=[call], is_last=False)
        yield ChatResponse(
            content=[call],
            is_last=True,
            usage=self._usage(call.name),
        )

    async def _answer_round(self, text: str) -> AsyncGenerator[ChatResponse, None]:
        for piece in _chunks(text)[:-1]:
            yield ChatResponse(content=[TextBlock(id="l4-answer", text=piece)], is_last=False)
        yield ChatResponse(
            content=[TextBlock(id="l4-answer", text=text)],
            is_last=True,
            usage=self._usage(text),
        )

    def _usage(self, text: str) -> ChatUsage:
        return ChatUsage(
            input_tokens=estimate_tokens(self.query),
            output_tokens=estimate_tokens(text),
            time=0.0,
            metadata={"simulated": True, "seed": self.seed, "model": self.model},
        )


def _chunks(text: str, size: int = 14) -> list[str]:
    if not text:
        return []
    return [text[index: index + size] for index in range(0, len(text), size)]


@dataclass
class GovernanceTaskTools:
    """把 OntologyReader 的 browse/resolve 两个读面挂成真实工具，并记录语义事件。"""

    reader: Any
    scope: Any
    collector: RunCollector

    def build(self) -> list[FunctionTool]:
        common = {
            "is_concurrency_safe": False,
            "permission": READ_ONLY_PERMISSION,
            "is_read_only": True,
        }
        return [
            FunctionTool(
                self.browse_terms,
                name="browse_terms",
                description="按关键词浏览本版本术语，返回命中的概念标识。",
                **common,
            ),
            FunctionTool(
                self.resolve_semantics,
                name="resolve_semantics",
                description="解析概念标识，返回该版本内的术语、映射与约束。",
                **common,
            ),
        ]

    async def browse_terms(self, query: str) -> ToolChunk:
        """Browse ontology terms in the pinned version.

        Args:
            query (str): the task keyword to browse.
        """
        result = self.reader.browse(
            self.scope,
            query=query,
            limit=L4_BROWSE_LIMIT,
            domain=None,
            kind=None,
        )
        items = list(result.results)
        payload = {
            "query": query,
            "returned_ids": [item.id for item in items],
            "scores": [getattr(item, "score", None) for item in items],
            "empty_hit": not items,
        }
        self.collector.record(SemanticEventName.ONTOLOGY_BROWSE, payload)
        return _json_response(payload)

    async def resolve_semantics(self, concept_ids: list[str]) -> ToolChunk:
        """Resolve concepts against the pinned version.

        Args:
            concept_ids (list[str]): concept identifiers to resolve.
        """
        resolved = self.reader.resolve(
            self.scope,
            ResolveRequest(concept_ids=list(concept_ids), depth=L4_RESOLVE_DEPTH),
        )
        payload = {
            "concept_ids": list(concept_ids),
            "returned_terms": [term.id for term in getattr(resolved, "terms", [])],
            "returned_mappings": [item.id for item in getattr(resolved, "mappings", [])],
            "returned_constraints": [item.id for item in getattr(resolved, "constraints", [])],
            "returned_relations": [
                (edge.source_id, edge.target_id) for edge in getattr(resolved, "relations", [])
            ],
        }
        self.collector.record(SemanticEventName.ONTOLOGY_RESOLVE, payload)
        return _json_response(payload)


def run_question(
    task: dict[str, Any],
    *,
    reader: Any,
    scope: Any,
    seed: int,
) -> dict[str, Any]:
    """离线跑通一条完整 Agent 任务链并给出结构化裁决（不抛异常：失败即结果）。"""
    collector = RunCollector()
    agent = Agent(
        name="governance-l4-task",
        system_prompt=L4_SYSTEM_PROMPT,
        model=GovernanceTaskModel(task["query"], seed=seed),
        toolkit=Toolkit(tools=GovernanceTaskTools(reader, scope, collector).build()),
        middlewares=[],
    )
    trace_anchor = hashlib.sha256(
        f"{task.get('task_id')}|{getattr(scope, 'ontology_ver', '')}|{seed}".encode()
    ).hexdigest()[:32]

    async def _drive() -> str:
        answer = ""
        async for event in agent.reply_stream(UserMsg("user", task["query"]), yield_final_msg=True):
            if isinstance(event, Msg):
                answer = event.get_text_content() or answer
        return answer

    error: str | None = None
    answer = ""
    try:
        answer = asyncio.run(_drive())
    except Exception as failure:  # 任务链断裂是评估结果，不是评估器的崩溃
        error = f"{type(failure).__name__}: {failure}"

    observed_terms: set[str] = set()
    observed_constraints: set[str] = set()
    fired: set[str] = set()
    for row in collector.events_payload():
        name, payload = row["name"], row["payload"]
        if name == SemanticEventName.ONTOLOGY_BROWSE.value:
            fired.add("browse")
            observed_terms.update(payload.get("returned_ids") or [])
        elif name == SemanticEventName.ONTOLOGY_RESOLVE.value:
            fired.add("resolve")
            observed_terms.update(payload.get("returned_terms") or [])
            observed_constraints.update(payload.get("returned_constraints") or [])

    expected_terms = set(task.get("expected_terms") or [])
    expected_constraints = set(task.get("expected_constraints") or [])
    passed = bool(
        error is None
        and fired == {"browse", "resolve"}
        and expected_terms <= observed_terms
        and expected_constraints <= observed_constraints
    )
    return {
        "task_id": task.get("task_id", ""),
        "passed": passed,
        "status": "succeeded" if error is None else "failed",
        "error": error,
        "trace_anchor": trace_anchor,
        "tool_events": sorted(fired),
        "observed_terms": sorted(observed_terms),
        "observed_constraints": sorted(observed_constraints),
        "answer": answer,
    }
