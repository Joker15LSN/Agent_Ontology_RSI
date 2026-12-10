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

工具按脚本顺序串行执行（`is_concurrency_safe=False`），因此事件次序稳定：`q_full_event_coverage` 落库为 `agent.plan_created` → `agent.team_spawned` ×2 → `agent.tool_retry` → `ontology.browse` → `ontology.resolve` → `agent.tool_retry` → `ontology.rule_applied`（非权威口径）→ `evaluation.rule_violation` → `agent.plan_revised` → `ontology.rule_applied`（强制口径）。重试事件由故障注入中间件在调用工具之前记录，故排在该工具自身事件之前。

八个语义事件名由 `contracts.SemanticEventName` 单点定义：`ontology.browse`、`ontology.resolve`、`ontology.rule_applied`、`agent.plan_created`、`agent.plan_revised`、`agent.team_spawned`、`agent.tool_retry`、`evaluation.rule_violation`。前六个由工具函数自身记录，`agent.tool_retry` 由工具层中间件按脚本注入的瞬时故障记录，`evaluation.rule_violation` 由 `MiddlewareBase.on_acting` 读取工具返回的 `applied`／`constraint_id`／`violation_detail` 记录，不由调用方推测。

### 语义事件核心字段

`contracts.CORE_EVENT_FIELDS` 是 §5.1 核心字段的单点来源，`missing_core_fields()` 供 `selfcheck` 断言流式帧、持久轨迹与 Span 事件三者沿用同一契约（同一条载荷经 `RunCollector.record` 分投影，不各自拼装）。

| 事件 | 核心字段 | 取值来源 |
| --- | --- | --- |
| `ontology.browse` | `query`、`returned_ids` | 工具入参与数据接缝返回值 |
| `ontology.resolve` | `concept_ids`、`returned_mappings`、`returned_constraints` | 同上，另附 `track_breakdown` |
| `ontology.rule_applied` | `constraint_id`、`applied` | 发布包强制口径与本次调用口径的比对 |
| `agent.plan_created` | `plan_id`、`plan_dag`、`parallel_groups`、`task_count`、`revision` | 读自 AgentScope 会话状态的计划节点与依赖边 |
| `agent.plan_revised` | 上一行字段 + `revision_reason` | `revision` 为同一运行内的真实计数；修订按脚本 `add_tasks` 追加节点 |
| `agent.team_spawned` | `team_id`、`spawned_roles`、`domains_covered`、`policy_rule_id` | 运行作用域团队累加的成员/角色/领域，`policy_rule_id` 取发布包治理规则 |
| `agent.tool_retry` | `tool_name`、`error_type`、`attempt_num`、`param_diff` | 脚本注入的故障类型；`param_diff` 为重试覆盖项与上次入参的真实差异 |
| `evaluation.rule_violation` | `check_id`、`constraint_id`、`auto_repaired` | `check_id` 为 `harness.CALIBER_CHECK_ID`；`auto_repaired` 表示同一次调用内已按强制口径重算并附 `repaired_amount_wan` |

计划节点、故障注入与组队领域都写在版本化种子 `docker/seed/demo-v1.json` 里，脚本解析器会拒绝空计划、跨步骤重复节点 id、引用未声明依赖的 `depends_on`，以及作用于脚本入参之外键名的 `retry_with`。

## 数据面

`RuntimeData` 是运行时读取业务与轨迹数据的唯一接口，两个适配器行为对等：`PostgresStore` 与 `InMemoryStore`。术语浏览在两端的匹配与打分规则一致（精确命中 `1.0`，包含匹配 `0.8`，按分数与 `concept_id` 排序），合同额以 `numeric` 聚合。SQL 里的 `LIKE` 通配符一律作为参数传入，psycopg 保留 `%` 作为占位符前缀。

写入路径先经 `Trajectory` 契约校验。校验通过则按 `created_at` 落入 `app.trajectory`／`app.trajectory_event` 的月分区，缺月时由 `ensure_partition()` 现场补建（该函数为 `SECURITY DEFINER`，使最小权限的 Demo 角色也能建分区）；缺失版本锚点或事件名未知则整条轨迹进入 `app.trace_quarantine`，运行以 `run_error` 结束。观测导出失败不影响轨迹，批次以与在线导出完全相同的 OTLP/JSON 文档写入 `app.observation_spool`，`replay-observations` 成功推送后标记完成、失败则累加 `attempts` 并保留原因。

轨迹的 `trace_id` 就是 OTel 128 位 trace id，运行根 span 为 `enterprise.agent.run`；`AnchorSpanProcessor` 从上下文变量给同一运行内的每个 span 补写 `enterprise.*` 锚点，因此 Tempo 中可直接按 `trace_id` 检索并核对锚点。同一条 OTLP 流经 Collector 分发给 Tempo 与 Langfuse：Langfuse v3 以 OTLP 接收 trace，其 trace id 即该 `trace_id`，因此 `done` 帧里的 id 也能直接用于 Langfuse 公开 API 的 `GET /api/public/traces/{id}` 与 `GET /api/public/observations?traceId=`（Basic 认证），无需旁路索引。Span 事件随 `span_to_otlp` 一并序列化，故补偿队列里的批次与在线导出是同一份文档。离线经验语料只保留字段白名单，`prompt`／`answer`／事件载荷逐段过 `REDACTION_VERSION` 规则并记录命中类型；手机号与证件号规则在十六进制 id 相邻处不匹配，避免 trace id 造成假阳性。事件载荷另按**字段名**结构化识别金额（`amount`／`money` 等词根，或 `_wan`／`_yuan` 单位后缀），把值替换为 `[已脱敏:金额]` 占位符而保留键，因为 `{"repaired_amount_wan": "2450.00"}` 这类已归一化的读数没有可供文本规则锚定的单位；§5.1 核心字段、布尔、数量与规则 id 因此仍逐字可读。`scan_for_leaks` 复用同一字段名识别器，所以结构化裸数值不会被判为干净。遮蔽只发生在语料构建侧：入库轨迹、`GET /api/traces/{id}` 与 SSE 帧保留原值。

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
- `ONTOLOGY_OBSERVABILITY=on` 才启用导出，默认 `off`；`observability` profile 现含 Collector、Tempo 与 Langfuse v3 自托管栈（`s3`＝RustFS 1.0.0、`s3-init` 建桶、`langfuse-postgres`／`langfuse-redis`／`langfuse-clickhouse`／`langfuse-worker`／`langfuse-web`），基础 Demo 的启动依赖不变。Langfuse 侧只用本 Demo 的隔离凭据，可用 `LANGFUSE_PUBLIC_KEY`／`LANGFUSE_SECRET_KEY` 等同名变量覆盖；`LANGFUSE_OTLP_BASIC_AUTH` 是注入 Collector 配置 pk:sk 的 base64。观测配置在 `docker/otel-collector.yaml` 与 `docker/tempo.yaml`。
- 新增 CLI 入口 `verify-langfuse <trace_id>`（轮询 Langfuse 公开 API，期望 `trace_found`、`trace_id_matches`、`observation_count`）；`verify-spans <trace_id>` 额外校验语义事件是否落在 Span 上，需 `events_complete`。
- 候选镜像名带 Compose 项目名（`ontology-rsi-api:<项目名>`，`api` 与 `migrate` 共用同一值），并行任务不再互相覆盖同名镜像；干净克隆仍按 README 命令启动。
- 种子版本 `demo-v1` 的 `seed` 由 `20261210` 升为 `20261211`：`q_compare_2026_regions` 增加一次 `resolve_semantics` 与修订节点，`q_full_event_coverage` 增加第二个 `spawn_member`、两处瞬时故障（其中一处带 `retry_with` 覆盖项）与修订节点，计划节点改为稳定可读 id。事件载荷字段为新增，向后兼容，前端无需改动即可继续渲染。
- 经验语料的 `REDACTION_VERSION` 由 `redact-v3` 升为 `redact-v4`，新增按字段名的结构化金额遮蔽。变化只在 `ontology-rsi build-experience` 写出的 `corpus.jsonl` 与 `GET /api/demo/experience`：金额字段的值变为 `[已脱敏:金额]`，键、`check_id`、布尔与数量保留；`build-experience` 回执的 `leaks` 现在同时覆盖文本规则与结构化裸数值。入库轨迹、`POST /api/runs` 的 SSE 帧、`GET /api/traces/{trace_id}` 与前端均未变化。
- 涉及迁移、API、事件、Demo 格式或前端容器对接时，在交付说明列出变化和受影响的已有入口。数据写入以版本化迁移与幂等种子为入口，持久化应用状态由 PostgreSQL 命名卷承载。
- Demo 数据可在隔离 Compose 项目中重建。角色隔离测试需使用应用和 Worker 的实际容器身份，包含成功、拒绝及失败重试的路径。

需求依据为《企业本体与 Agent Harness 双层协同自进化系统：架构设计、核心算法与工程落地指南》。[迭代计划](roadmap.md) 已按章节登记功能与验收口径，原稿是本机来源。[技术规格原稿](</Users/liusongnan/.gemini/antigravity/brain/7eb7ba36-a686-4cd7-a402-7a41a3d27dea/technical_implementation_spec.md)
