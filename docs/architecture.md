# 架构与契约

## 初始化与运行形态

浏览器只访问 Nginx 容器。静态 React 页面由 Nginx 托管，`/api/` 通过同源代理访问 Python API。FastAPI 通过 Compose 网络访问 PostgreSQL 17。数据库初始化启用 `vector`、`btree_gist` 和 `pg_trgm`，API 使用单独的 Demo 登录角色连接。初始化的 `GET /api/health` 检查 PostgreSQL 连通性，`GET /api/demo/trace` 从共享契约生成固定合成轨迹。页面可加载轨迹和展开事件载荷。

迭代 1 在这条链路接上真实 AgentScope 运行时、确定性模型适配器、SSE、轨迹持久化和迁移／种子服务。迭代 3 增加 MCP 容器，后续为 Evaluation、Evolution 和 Scheduler 增加独立 Worker，并按需要启用观测 profile。部署组件优先从 [迭代计划的镜像表](roadmap.md#技术与部署约定) 取本地镜像。

## 运行接口：入参、事件次序与失败行为

一条运行只经 `RunHarness.stream(question_id)` 产生，HTTP 层与 CLI 复用同一接口。下表是调用方需要知道的全部约定。

| 入口 | 入参 | 成功输出 | 失败行为 |
| --- | --- | --- | --- |
| `GET /api/demo/questions` | 无 | `[{id, prompt, scenario, demo_version, release_bundle_id, covers_events}]`，来自版本化种子 | 数据库不可用时 `503` |
| `POST /api/runs` | `{"question_id": "<种子内 id>"}` | `text/event-stream`，帧序见下 | 未知或缺失 `question_id` 在开始流式之前返回 `404`／`422` JSON |
| `GET /api/traces/{trace_id}` | 32 位十六进制轨迹 id | `envelope`、`events`（按 `seq` 排序）与 `prompt`／`answer`／`status`／`model_mode`／`demo_version`／`duration_ms`／`created_at` | 不存在时 `404`；仅缺锚点的轨迹已进隔离队列，同样 `404` |
| `GET /api/demo/quarantine` | 可选 `limit` | 隔离行列表，含 `reason` 与原始文档 | — |
| `GET /api/demo/spool` | 无 | 观测端点、启用状态、`pending` 与落盘批次（含 `attempts`、`last_error`、原样 OTLP/JSON） | — |
| `GET /api/demo/experience` | 可选 `limit` | 语料路径与最近的脱敏记录 | — |
| `GET /api/demo/stats` | 无 | 轨迹数、事件数、分区数、隔离数、补偿队列、导出／落盘批次、`demo_version` | — |
| `GET /api/health`、`GET /api/demo/trace` | 无 | 基线约定不变：`{"status":"ready"}` 与固定合成轨迹 | 数据库不可达时健康检查降级 |

SSE 帧次序固定：

1. 恰好一帧 `started`，`data.envelope` 为序列化后的 `TraceEnvelope` 全字段，含 `trace_id` 与九个 `enterprise.*` 版本锚点；
2. 任意多帧 `text_delta`（`{"text": ...}`）与 `semantic_event`（`{"name", "payload"}`），按 AgentScope 循环的真实产出顺序交错；
3. 恰好一帧结束帧。轨迹成功持久化时为 `done`（`{"trace_id": ...}`）；运行异常或校验未通过时为 `run_error`（`{"message", "trace_id"}`），且不出现 `done`。

工具按脚本顺序串行执行（`is_concurrency_safe=False`），因此事件次序稳定：`q_full_event_coverage` 落库为 `agent.plan_created` → `agent.team_spawned` → `ontology.browse` → `ontology.resolve` → `agent.tool_retry` → `ontology.rule_applied`（非权威口径）→ `evaluation.rule_violation` → `agent.plan_revised` → `ontology.rule_applied`（强制口径）。

八个语义事件名由 `contracts.SemanticEventName` 单点定义：`ontology.browse`、`ontology.resolve`、`ontology.rule_applied`、`agent.plan_created`、`agent.plan_revised`、`agent.team_spawned`、`agent.tool_retry`、`evaluation.rule_violation`。前六个由工具函数自身记录，`agent.tool_retry` 由工具层中间件按脚本注入的瞬时故障记录，`evaluation.rule_violation` 由 `MiddlewareBase.on_acting` 读取工具返回的 `applied`／`constraint_id`／`violation_detail` 记录，不由调用方推测。

## 数据面

`RuntimeData` 是运行时读取业务与轨迹数据的唯一接口，两个适配器行为对等：`PostgresStore` 与 `InMemoryStore`。术语浏览在两端的匹配与打分规则一致（精确命中 `1.0`，包含匹配 `0.8`，按分数与 `concept_id` 排序），合同额以 `numeric` 聚合。SQL 里的 `LIKE` 通配符一律作为参数传入，psycopg 保留 `%` 作为占位符前缀。

写入路径先经 `Trajectory` 契约校验。校验通过则按 `created_at` 落入 `app.trajectory`／`app.trajectory_event` 的月分区，缺月时由 `ensure_partition()` 现场补建（该函数为 `SECURITY DEFINER`，使最小权限的 Demo 角色也能建分区）；缺失版本锚点或事件名未知则整条轨迹进入 `app.trace_quarantine`，运行以 `run_error` 结束。观测导出失败不影响轨迹，批次以与在线导出完全相同的 OTLP/JSON 文档写入 `app.observation_spool`，`replay-observations` 成功推送后标记完成、失败则累加 `attempts` 并保留原因。

轨迹的 `trace_id` 就是 OTel 128 位 trace id，运行根 span 为 `enterprise.agent.run`；`AnchorSpanProcessor` 从上下文变量给同一运行内的每个 span 补写 `enterprise.*` 锚点，因此 Tempo 中可直接按 `trace_id` 检索并核对锚点。离线经验语料只保留字段白名单，`prompt`／`answer`／事件载荷逐段过 `REDACTION_VERSION` 规则并记录命中类型；手机号与证件号规则在十六进制 id 相邻处不匹配，避免 trace id 造成假阳性。

## 执行面与进化面

| 边界 | 职责 |
| --- | --- |
| 线上执行面 | 会话开始选择并固定 `ReleaseBundle(O,H,M)`。按授权访问语义和工具，输出结构化轨迹。会话运行中继续使用起始包。 |
| 离线进化面 | 从授权轨迹和冻结数据构建候选，回放、统计与审批都按候选版本执行。独立身份读取盲测集，向其他服务返回授权结果。 |
| 发布控制 | 由确定性程序检查兼容性、门控结果与审批证据，再切换权重或回滚。关键动作记录操作者、候选、当前版本与审计事件。 |
| React 工作台 | 发起授权请求并呈现服务端状态、结果和错误。高代价或改变状态的操作通过 API 请求并关联任务或审计 ID。 |

## 影响其他任务的契约变更

- 出站轨迹可通过 `Trajectory` 校验。`envelope` 使用 `enterprise.*` 字段作为序列化版本锚点，`events` 采用名称与对象载荷。现有 CLI 和浏览器共用该契约。
- 迭代 1 新增 `POST /api/runs`、`GET /api/traces/{trace_id}` 与三个 Demo 观测入口；`GET /api/health` 与 `GET /api/demo/trace` 保持基线不变，`GET /api/demo/questions` 在 `id`、`prompt` 之外附带场景与版本字段，前端可选消费。
- `ONTOLOGY_OBSERVABILITY=on` 才启用导出，默认 `off`；Collector 与 Tempo 位于 `observability` profile，不改变基础 Demo 的启动依赖。观测配置在 `docker/otel-collector.yaml` 与 `docker/tempo.yaml`。
- 涉及迁移、API、事件、Demo 格式或前端容器对接时，在交付说明列出变化和受影响的已有入口。数据写入以版本化迁移与幂等种子为入口，持久化应用状态由 PostgreSQL 命名卷承载。
- Demo 数据可在隔离 Compose 项目中重建。角色隔离测试需使用应用和 Worker 的实际容器身份，包含成功、拒绝及失败重试的路径。

需求依据为《企业本体与 Agent Harness 双层协同自进化系统：架构设计、核心算法与工程落地指南》。[迭代计划](roadmap.md) 已按章节登记功能与验收口径，原稿是本机来源。[技术规格原稿](</Users/liusongnan/.gemini/antigravity/brain/7eb7ba36-a686-4cd7-a402-7a41a3d27dea/technical_implementation_spec.md)
