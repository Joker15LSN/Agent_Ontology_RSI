"""The MCP face of the same read interface, over Streamable HTTP.

Three tools, no read rules.  Each one authenticates the bearer token attached to the
call, asks :func:`~agent_ontology_rsi.ontology.scope.scope_for` for the resulting
authority, and then calls the very same reader method the HTTP routes call — which is
why a tenant, a domain grant, a version anchor or a temporal slice cannot behave
differently depending on whether the workbench or an Agent asked.

The gateway is deliberately not a second implementation of authorization: it is a second
*transport*.  A request without a valid Demo credential never reaches a tool, because the
ASGI gate below stops it at the edge, and each tool still re-derives the identity from
that same header so the scope is built in exactly one place.
"""

from __future__ import annotations

from typing import Any

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.context import Context
from mcp.server.transport_security import TransportSecuritySettings
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send

from ..identity import authenticate
from ..runtime import Settings
from .contracts import InvalidFilter, OntologyFailure, ResolveRequest, Scope as ReadScope
from .http import DEFAULT_BROWSE_LIMIT, MAX_BROWSE_LIMIT, make_reader
from .reader import OntologyReader
from .scope import scope_for

SERVER_NAME = "ontology-rsi-mcp"
MCP_PATH = "/mcp"
# DNS-rebinding protection stays on, so every Host the Demo actually uses is listed: the published
# loopback port, and the Compose service name the api container reaches the gateway by.
ALLOWED_HOSTS = ["127.0.0.1:*", "localhost:*", "mcp:*"]


def build_server(settings: Settings, reader: OntologyReader | None = None) -> MCPServer:
    """The tools, bound to one reader adapter and one settings object."""
    server = MCPServer(
        name=SERVER_NAME,
        instructions=(
            "企业经营本体只读工具。租户、业务域权限与本体版本由服务端从凭据解析，"
            "工具参数只能选择时间切片（as_of／known_at）。返回体有 token 上限："
            "manifest <800、browse <1500、resolve <6000。"
        ),
    )
    active = reader or make_reader(settings)

    def scope(ctx: Context, as_of: str | None, known_at: str | None) -> ReadScope:
        headers = ctx.headers or {}
        identity = authenticate(settings, headers.get("authorization"))
        if identity is None:
            raise OntologyFailure("需要有效的 Demo Bearer 凭证")
        return scope_for(settings, identity, release=active.release, as_of=as_of, known_at=known_at)

    @server.tool()
    def get_ontology_manifest(ctx: Context, as_of: str | None = None, known_at: str | None = None) -> dict[str, Any]:
        """读取当前授权下的本体索引：业务域、实体类别、重点指标与协议元信息。

        没有版本参数——版本由服务端锚定。返回 {version, slice, domains, kinds, featured, counts, protocol}。
        """
        try:
            return active.manifest(scope(ctx, as_of, known_at)).model_dump(mode="json")
        except OntologyFailure as error:
            return _failure(error)

    @server.tool()
    def browse_semantics(
        ctx: Context,
        q: str,
        limit: int = DEFAULT_BROWSE_LIMIT,
        domain: str | None = None,
        kind: str | None = None,
        as_of: str | None = None,
        known_at: str | None = None,
    ) -> dict[str, Any]:
        """按关键词混合检索本体概念（别名精确命中 + 三元组相似 + 向量近邻，加权 RRF 融合）。

        只返回该身份在当前时间切片下可读的概念，排序由服务端决定；limit 取值 1–50。
        """
        try:
            if not 1 <= limit <= MAX_BROWSE_LIMIT:
                raise InvalidFilter(f"limit 需在 1–{MAX_BROWSE_LIMIT} 之间，收到 {limit}")
            return active.browse(
                scope(ctx, as_of, known_at),
                query=q,
                limit=limit,
                domain=domain,
                kind=kind,
            ).model_dump(mode="json")
        except OntologyFailure as error:
            return _failure(error)

    @server.tool()
    def resolve_semantics(
        ctx: Context,
        concept_ids: list[str],
        depth: int = 1,
        as_of: str | None = None,
        known_at: str | None = None,
        include_mappings: bool = True,
        include_constraints: bool = True,
        include_evidence: bool = False,
    ) -> dict[str, Any]:
        """取概念详情及其邻域：术语、关系子图、物理映射、业务规则与证据指针。

        图遍历带深度上限与环保护；未通过整图授权（端点不可读）的关系不进入返回体——
        其 id、端点与结构线索一概没有，裁剪记录只留在服务端日志。响应只引用该授权
        与切片下可读的标识。
        """
        try:
            request = ResolveRequest(
                concept_ids=list(concept_ids),
                depth=depth,
                as_of=as_of,
                known_at=known_at,
                include_mappings=include_mappings,
                include_constraints=include_constraints,
                include_evidence=include_evidence,
            )
            return active.resolve(scope(ctx, as_of, known_at), request).model_dump(mode="json")
        except OntologyFailure as error:
            return _failure(error)
        except ValueError as error:
            return _failure(InvalidFilter(f"请求参数不合法：{error}"))

    return server


def _failure(error: OntologyFailure) -> dict[str, Any]:
    return {"error": {"code": error.status, "detail": error.detail}}


class BearerGate:
    """ASGI middleware: no tool call is dispatched without a verified credential."""

    def __init__(self, app: ASGIApp, settings: Settings) -> None:
        self._app = app
        self._settings = settings

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http":
            header = next(
                (value.decode() for key, value in scope.get("headers", ()) if key.lower() == b"authorization"),
                None,
            )
            if authenticate(self._settings, header) is None:
                response = JSONResponse({"detail": "需要有效的 Demo Bearer 凭证"}, status_code=401)
                await response(scope, receive, send)
                return
        await self._app(scope, receive, send)


def build_app(settings: Settings, reader: OntologyReader | None = None) -> ASGIApp:
    """The deployable ASGI app: Streamable HTTP MCP behind the Demo bearer gate."""
    server = build_server(settings, reader)
    return BearerGate(
        server.streamable_http_app(
            streamable_http_path=MCP_PATH,
            stateless_http=True,
            json_response=True,
            transport_security=TransportSecuritySettings(allowed_hosts=ALLOWED_HOSTS),
        ),
        settings,
    )


def create_app() -> ASGIApp:
    """Uvicorn factory entry: ``uvicorn --factory agent_ontology_rsi.ontology.mcp:create_app``."""
    return build_app(Settings.from_env())
