# 架构与契约

## 初始化与运行形态

浏览器只访问 Nginx 容器。静态 React 页面由 Nginx 托管，`/api/` 通过同源代理访问 Python API。FastAPI 通过 Compose 网络访问 PostgreSQL 17。数据库初始化启用 `vector`、`btree_gist` 和 `pg_trgm`，API 使用单独的 Demo 登录角色连接。初始化的 `GET /api/health` 检查 PostgreSQL 连通性，`GET /api/demo/trace` 从共享契约生成固定合成轨迹。页面可加载轨迹和展开事件载荷。

迭代 1 在这条链路接上真实 AgentScope 运行时、确定性模型适配器、SSE、轨迹持久化和迁移／种子服务。迭代 2 增补一次性 `eval-bootstrap`（物化冻结快照、题库与入口目录）与常驻 `eval-worker`（唯一持有 evaluator 连接串的独立判分容器，不映射端口），并新增同源 `/api/evaluations/*`；`api` 不依赖 `eval-bootstrap`，评测资产缺失时工作台照常启动。迭代 3 增加 MCP 容器，后续为 Evolution 和 Scheduler 增加独立 Worker，并按需要启用观测 profile。部署组件优先从 [迭代计划的镜像表](roadmap.md#技术与部署约定) 取本地镜像。

## 运行接口：入参、事件次序与失败行为

一条运行只经 `RunHarness.stream(question_id)` 产生，HTTP 层与 CLI 复用同一接口。下表是调用方需要知道的全部约定。

| 入口 | 入参 | 成功输出 | 失败行为 |
| --- | --- | --- | --- |
| `GET /api/demo/questions` | 无 | `[{id, prompt, scenario, demo_version, release_bundle_id, covers_events}]`，来自版本化种子 | 数据库不可用时 `503` |
| `POST /api/runs` | `{"question_id": "<种子内 id>"}` | `text/event-stream`，帧序见下 | 未知或缺失 `question_id` 在开始流式之前返回 `404`／`422` JSON |
| `GET /api/traces/{trace_id}` | 32 位十六进制轨迹 id | `envelope`、`events`（按 `seq` 排序）与 `prompt`／`answer`／`status`／`model_mode`／`demo_version`／`duration_ms`／`created_at`，另附写入时盖章的 `tenant`／`owner_subject`／`owner_role`／`owner_department`／`visibility`／`effective_domains` | 不存在时 `404`；仅缺锚点的轨迹已进隔离队列，同样 `404`。公开轨迹沿用匿名入口；受限轨迹无凭证或凭证无效为 `401`，身份有效但越界（跨租户、跨部门、非本人个人轨迹、角色无经验作用域）为 `404`，与未知 id 同形 |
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
| `agent.team_spawned` | `team_id`、`spawned_roles`、`domains_covered`、`policy_rule_id` | 运行作用域团队累加的成员/角色/领域，`policy_rule_id` 取发布包治理规则。`domains_covered` 只列成员**实际生效**的授权域（与 `member_scope_hash` 同源，来自收窄后的 grant），脚本申请但被作用域拒绝的域进 `widening_rejected`，不冒充覆盖 |
| `agent.tool_retry` | `tool_name`、`error_type`、`attempt_num`、`param_diff` | 脚本注入的故障类型；`param_diff` 为重试覆盖项与上次入参的真实差异 |
| `evaluation.rule_violation` | `check_id`、`constraint_id`、`auto_repaired` | `check_id` 为 `harness.CALIBER_CHECK_ID`；`auto_repaired` 表示同一次调用内已按强制口径重算并附 `repaired_amount_wan` |

计划节点、故障注入与组队领域都写在版本化种子 `docker/seed/demo-v1.json` 里，脚本解析器会拒绝空计划、跨步骤重复节点 id、引用未声明依赖的 `depends_on`，以及作用于脚本入参之外键名的 `retry_with`。

## 数据面

`RuntimeData` 是运行时读取业务与轨迹数据的唯一接口，两个适配器行为对等：`PostgresStore` 与 `InMemoryStore`。术语浏览在两端的匹配与打分规则一致（精确命中 `1.0`，包含匹配 `0.8`，按分数与 `concept_id` 排序），合同额以 `numeric` 聚合。SQL 里的 `LIKE` 通配符一律作为参数传入，psycopg 保留 `%` 作为占位符前缀。

写入路径先经 `Trajectory` 契约校验。校验通过则按 `created_at` 落入 `app.trajectory`／`app.trajectory_event` 的月分区，缺月时由 `ensure_partition()` 现场补建（该函数为 `SECURITY DEFINER`，使最小权限的 Demo 角色也能建分区）；缺失版本锚点或事件名未知则整条轨迹进入 `app.trace_quarantine`，运行以 `run_error` 结束。观测导出失败不影响轨迹，批次以与在线导出完全相同的 OTLP/JSON 文档写入 `app.observation_spool`，`replay-observations` 成功推送后标记完成、失败则累加 `attempts` 并保留原因。

轨迹的 `trace_id` 就是 OTel 128 位 trace id，运行根 span 为 `enterprise.agent.run`；`AnchorSpanProcessor` 从上下文变量给同一运行内的每个 span 补写 `enterprise.*` 锚点，因此 Tempo 中可直接按 `trace_id` 检索并核对锚点。同一条 OTLP 流经 Collector 分发给 Tempo 与 Langfuse：Langfuse v3 以 OTLP 接收 trace，其 trace id 即该 `trace_id`，因此 `done` 帧里的 id 也能直接用于 Langfuse 公开 API 的 `GET /api/public/traces/{id}` 与 `GET /api/public/observations?traceId=`（Basic 认证），无需旁路索引。Span 事件随 `span_to_otlp` 一并序列化，故补偿队列里的批次与在线导出是同一份文档。离线经验语料只保留字段白名单，`prompt`／`answer`／事件载荷逐段过 `REDACTION_VERSION` 规则并记录命中类型；手机号与证件号规则在十六进制 id 相邻处不匹配，避免 trace id 造成假阳性。事件载荷另按**字段名**结构化识别金额（`amount`／`money` 等词根，或 `_wan`／`_yuan` 单位后缀），把值替换为 `[已脱敏:金额]` 占位符而保留键，因为 `{"repaired_amount_wan": "2450.00"}` 这类已归一化的读数没有可供文本规则锚定的单位；§5.1 核心字段、布尔、数量与规则 id 因此仍逐字可读。`scan_for_leaks` 复用同一字段名识别器，所以结构化裸数值不会被判为干净。遮蔽只发生在语料构建侧：入库轨迹、`GET /api/traces/{id}` 与 SSE 帧保留原值。

## 评测面：入口、状态机与权限

评测是独立的一条纵深：`evaluation/ledger.py` 的 seams 只有一个接口面——两个账本视角（`AppEvaluationLedger` 供 HTTP 与提交侧，`EvaluationWorkerLedger` 供 Worker 判分侧）加一个 `InMemoryLedger` 适配器，三者方法名一致，自检与线上跑同一条链。`evaluation/worker.py::ReplayWorker` 是唯一推进状态的执行体。

| 入口 | 入参 | 成功输出 | 失败行为 |
| --- | --- | --- | --- |
| `GET /api/evaluations/options` | 仅凭证 | `{identity, can_start, options[]}`，`options` 只含 id／label／mode／题数 | 无凭证或凭证无效 `401` |
| `POST /api/evaluations/runs` | `{"option_id": ...}` | `202` + 运行行（`status: queued`、版本锚点、种子、`progress.total`） | 未知入口 `404`；角色不在该入口 `allowed_roles` `403` |
| `GET /api/evaluations/runs` | 可选 `limit`（1–50） | 调用方有权读取的运行行列表（汇总态） | 无凭证 `401` |
| `GET /api/evaluations/runs/{run_id}` | 运行 id | 与流式帧同构的一份汇总 | 无权或不存在一律 `404` |
| `GET /api/evaluations/runs/{run_id}/events` | 运行 id | `text/event-stream`，`event: run`，仅在 `(status, progress.completed)` 变化时发帧，终态帧后关闭 | 开始流式之前 `404`；`EVAL_STREAM_HORIZON_SECONDS` 内未到终态则静默收尾，由调用方回读 |

身份只从 `Authorization: Bearer <Demo 凭证>` 推导（`identity.py`，HS256，密钥 `ONTOLOGY_DEMO_SECRET`）：签名不符、格式错误、过期或角色未知一律 `401`，请求体与查询参数里的角色一律不读。可读性由"发起者本人 或 角色在该入口 `reader_roles` 内"决定，两者都不满足按不存在处理，因此 `404` 同时表达"无此运行"与"无权读取"；进化角色在冻结期内读滚动批次同样按 `404`（详情、历史列表、SSE 三条路径共用 `ledger._may_read` 这同一判定，且冻结检查排在"本人发起"之后——自称发起者抬不动这道门），解冻后按授权恢复可读，evaluator 角色在冻结期内仍可判题。**进化身份读授权聚合的正式入口只有这五个同源 HTTP 接口**：`demo_evolution` 数据库角色对 `app.evaluation_run`、`app.eval_metric_baseline` 与 `app.eval_freeze_window` 都不持有任何权限（迁移 0004 撤回了 0002/0003 遗留的旧授权），授权判定因此没有数据库旁路。任何响应都不含题干、oracle、逐题判定与偏差池：逐题结果写在 `evaluation.run_item`／`evaluation.replay_trace`，与题库同 schema，只有 `demo_evaluator` 有 USAGE，`demo_app` 与 `demo_evolution` 连查询都会因 schema 权限被拒。

运行状态机与写入权限：

| 状态 | 进入条件 | 谁能写 |
| --- | --- | --- |
| `queued` | 提交通过角色校验并绑定当时的四个版本锚点 | `demo_app`（仅 INSERT／SELECT） |
| `running` | Worker 以 `FOR UPDATE SKIP LOCKED` 取到最早一条 | 只有 `demo_evaluator` |
| `succeeded` | 全部题目×种子判分完、汇总与八维基线落库 | 只有 `demo_evaluator` |
| `failed` | Worker 异常收尾（`error` 为异常类型与消息）或心跳超时被 `abandon_stale()` 标记 `worker heartbeat lost` | 只有 `demo_evaluator` |

`REVOKE UPDATE, DELETE ON app.evaluation_run FROM demo_app` 使页面侧无法伪造状态或抹掉运行；`eval-verify` 对两个受限身份各跑一次 UPDATE／DELETE 探针（用不存在的 id 命中零行并回滚），期望 `DENIED`。心跳由 `heartbeat()` 按题递增 `progress`，Worker 重启时先回收失联运行，队列不会因容器被杀而卡死。

版本锚点与固定／滚动隔离：运行行携带 `snapshot_version`／`dataset_version`／`evaluation_version`／`model_version` 与 `seeds`，全部取提交当时的值。**评测运行的锚点单点来源是 `app.eval_dataset_version`**：提交时按入口登记的 `dataset_version` 解析出快照／评测／模型三个版本并写进运行行，Worker 的题库读取、逐题包络与 HTTP／SSE 响应都只复用运行行这一份值；`app.release_bundle` 只为在线工作台与评测包络补 D01 的 `harness`／`tool_registry`／`ontology` 等发布字段，不再决定 `data_snapshot`／`evaluation_version`。登记缺失（如指向未物化的版本）一律 `EvalAnchorUnavailable`，不静默回退到最新数据。固定集（core／dev／blind）与滚动集（rolling，按 `window_key` 分批）在同一套资产里以 `set_key` 区分，`opt-full-554` 展开为 `core+dev+blind` 三集，`opt-rolling` 只取当前批次的样本，两者的通过率互不掺水。滚动批次在提交时由注入时钟解析出**最近一个已闭合**的周（闭合点当刻即可用，含边界）并写入 `window_key`；`app.eval_freeze_window` 记录 `(set_key, window_key)` 到冻结区间的映射，`window_key` 缺失的滚动运行归因不明，按 fail-closed 处理。冻结判定的时钟只有一个受信来源：服务端进程内的 `clock_now(settings)`，取值 `ONTOLOGY_DEMO_CLOCK`（由操作者注入容器环境，`api` 与 `eval-worker` 同源）回退进程墙钟；`eval-freeze --at <ISO8601>` 把同一时刻作为入参注入，同一个时刻总得到同一份 `frozen_now`／`open_now`，不读业务数据里的时间字段。这条判定只在 `ledger._may_read` 一处执行，读者侧不携带任何时刻入参：请求体、查询参数与数据库会话状态都抬不动这道门。迁移 0003 曾在 SQL 侧加 `app.demo_clock()`（读 `ontology.demo_clock` GUC）与按它判定的投影视图，但 PostgreSQL 的两段式自定义参数任何会话都能自行 `SET`，等于把授权边界交到读者手里，因此迁移 0004 撤下该函数与视图，SQL 不再参与冻结判定。

Ground Truth 只现算、不预写（规格 §5.4 策略 B）：每题绑定一份 oracle 工件（读取规格 + SQL 文本或注册模拟 API + 表达式 + 指纹），`materialize` 落库时剥掉 `truth_preview` 字符串，因此 `evaluation.question` 里没有可直接判分的答案。Worker 按题目自己绑定的路径在冻结快照上实时重建：`sql` 走快照查询，`api` 走 `registered_apis()` 的注册 SQL 孪生实现，两条路径共用同一 `spec`；`policy` 类安全题无真值，判分看是否命中拒绝。任一路径不可执行（参数缺失、无匹配行、非数值）抛 `OracleUnavailable`，该题判为"真值重建失败"，绝不回退到存好的答案。

失败行为汇总：提交阶段的问题（未知入口、无权、无效凭证）在流式开始前以普通 JSON 状态码返回；锚点解析不出来（题库版本未登记）与注入时钟之前没有已闭合批次，分别以 `EvalAnchorUnavailable`／`RollingBatchUnavailable` 冒泡为 `409`，CLI 侧对应退出码 2——都是拒绝提交，而不是落一条指向"最新数据"的运行行。Worker 侧异常只影响该次运行——已记录的第 i 项保留，运行置 `failed` 并写 `error`，其余排队运行继续被同一 Worker 消费；锚点核验不一致（运行行 vs 登记 vs 快照头）同样走 `EvalAnchorUnavailable`，宁可判失败也不读错题；`eval-full` 的 `summary` 缺项时 `eval-report` 仍返回运行行与已落库基线；观测栈不可达只让 `eval-worker` 固定 `ONTOLOGY_OBSERVABILITY=off`，评测链不依赖导出结果。

判分口径与基线：三种子逐题通过率的标准差取**总体标准差（ddof=0）、单位为百分点**，`summary.stddev_definition` 随结果一起返回，`within_two_pp` 以 `pass_rate_stddev_pp < 2.0` 判定（规格 §5.4 的 <2 pp 口径）。八维基线（本体质量／检索质量／任务质量／规划质量／执行效率／稳定性／安全性／进化质量）由 `baseline_rows()` 产出，每行含 `formula` 与 `untested_items`，落 `app.eval_metric_baseline`；本轮 Demo 不覆盖的项以 `value: null` 保留，而不是静默缺席。安全回归的硬红线是 `security_redline`：`policy` 类题目的命中数必须等于题目数，否则为 `fail`。

## 语义读取面：一个接口、两个适配器、两个传输面

迭代 3 的本体读取只有一个接口面：`ontology/reader.py::OntologyReader` 的 `manifest／browse／resolve` 三个方法。`SeedOntology`（版本化种子、内存）与 `PostgresOntology`（PG17 + RLS）实现同一 Protocol，融合、双轨合并、预算裁剪与遍历规则全部收在共享函数里（`fuse_rrf`／`merge_concepts`／`fit_list_budget`／`visible_in`），`ontology-verify` 的 `adapter_agreement` 逐角色×逐切片核对两适配器的返回集合与拒绝状态——读规则不存在第二份实现，也就不可能各说各话。HTTP（`/api/ontology/*`，工作台同源）与 MCP（Streamable HTTP 网关）是同一接口的两个传输面，各自的鉴权都只从 `Authorization: Bearer <Demo 凭据>` 出发，任何一侧都改不了另一侧的行为。

授权与切片的单点在 `ontology/scope.py::scope_for`：验签后的 `Identity.role` 查 `ROLE_GRANTS` 得到租户、业务域与 ACL 标签；本体版本取适配器的 `ontology.release` current 行（镜像 `app.release_bundle` 的只读绑定规则）；`as_of`／`known_at` 是调用方仅有的两个时态入参，经 `parse_instant` 强制带时区、限 1970–2100，缺省回落受信 `ONTOLOGY_DEMO_CLOCK`。请求里的 `role`／`tenant_id` 一类字段没有读取路径——`ResolveRequest` 用 `extra="forbid"` 直接拒收。角色→授权映射：`operator`＝T_ACME×operation_360；`domain_analyst`＝T_ACME×(operation_360＋hr_360)、带 `finance_reader`／`hr_cost_reader` ACL 标签；`tenant_b_operator`＝T_NORTH×operation_360；其余角色 `403`。失败语义集中在 `contracts.OntologyFailure`：`401` 缺凭据/验签失败、`403` 无授权角色、`404` 未知或不可读目标（未知与无权同一个码，不泄露他租户概念是否存在）、`422` 过滤参数无效；`browse` 路由内的参数解析也在同一失败翻译内，不会漏成 `500`。

数据库边界：迁移 0005 建 `ontology` schema（owner 为不可登录的 `ontology_owner`），六类内容表（concept/term/relation/mapping/constraint_rule/evidence）全部 `ENABLE + FORCE ROW LEVEL SECURITY` 并只挂 SELECT 策略，租户／域／版本／ACL 谓词读 `app.ontology_tenant` 等四个事务级 GUC；双时态用 `[valid_from, valid_to)` 闭开区间 + `btree_gist` 排他约束（同版本同轨道禁重叠）+ 复合外键（边端点必须落在同租户同版本已登记概念）。`demo_ontology` 只有 USAGE+SELECT、无 BYPASSRLS，`demo_app` 对整个 schema 无权限（探针 42501）。连接池 `OntologyPool.borrow(scope)` 在事务内 `set_config(..., true)` 绑定身份、事务结束即失效：`ontology-verify` 的 `connection_pool` 节以"租户 A→B→A 三次借用命中同一后端进程、可见行数随之切换又复原、归还后残留 GUC 为空且读到 0 行"作为身份不残留的行为证据。检索三腿（精确别名、`pg_trgm` 表达式索引、pgvector hnsw 近邻）在 SQL 内各自限量，RRF 加权融合与双时态谓词同语句执行；递归 CTE 带 `visited` 防环与深度上限（`MAX_DEPTH=3`）；未通过整图授权（端点不可见）的边在响应体中不留任何标识——`relation_id`、端点、跳数与计数一概不进公开负载，telemetry 也不带排除项或可识别的结构线索，裁剪记录只落服务端受控日志（`reader.record_graph_trim`）。Mapping／Constraint／Evidence 的 `target_ids` 引用列表只保留同一授权与切片下可读的标识，`manifest` 的 `counts.relations` 亦按整图授权计数——通过授权的行不得洗出未授权的标识。向量来自合成确定性 embedding（字符 n-gram 哈希，`seed.py::embedding_for`），默认栈无任何外部模型依赖。

Token 预算：`manifest <800`、`browse <1500`、`resolve <6000`，计量口径为文档化的 `demo-tokens-v1` 估计器（对序列化 JSON 逐 CJK 字符、逐 ASCII 词、逐标点计数），读取端裁剪到限而非截断记录；实测对照 tiktoken `cl100k_base` 恒低于估计值（见 README 迭代 3 节）。响应头 `X-Demo-Ontology-*` 随体给数。延迟验收 `<150 ms`（MCP P99）由 `ontology-bench` 在版本／切片／并发／样本数固定的前提下记录冷暖缓存与三路（库内、HTTP、MCP）分位数。

## 治理面：候选状态机、原子 Patch 与四层门控

状态机的唯一真相在 `governance/contracts.py::LEGAL_TRANSITIONS`，账本（`ledger.py`）在每次转换时按表校验、引擎（`engine.py`）只沿合法边推进——工作台、CLI 与验收读到的都是同一张转换表。主干为 `DETECTED → EVIDENCE_COLLECTED → GAP_ANALYZED → PATCH_PROPOSED → VALIDATED → IMPACT_ANALYZED → GATED → PENDING_APPROVAL → PUBLISHED/REJECTED`；两条分支边刻意挂在 **IMPACT_ANALYZED** 而不是 GATED：引擎正是在评估影响面时就跑四层门控，达标才进 GATED，未达标且预算内走 `retry` 边回 `GAP_ANALYZED` 重新出 Patch，预算耗尽走 `exhaust` 边进 `INCOMPLETE` 并把候选事务整体回滚（`governance-verify` 的 retry 证明即读这两条边）。GATED 之后只有两个出口：L1 档自动 `PUBLISHED`，L2/L3 档进 `PENDING_APPROVAL` 等人签批；`PUBLISHED → ROLLED_BACK` 是唯一的退役边；`REJECTED`／`INCOMPLETE`／`ROLLED_BACK` 为终态，`drive()` 遇终态立即返回，因此中断后的重放安全。

Patch DSL 共 11 个操作（`patch.py::_HANDLERS`）：`ADD_CONCEPT`／`ADD_ALIAS`／`ADD_PROPERTY`／`ADD_RELATION`／`UPDATE_MAPPING`／`UPDATE_RULE`／`DEPRECATE_CONCEPT`／`MERGE_CONCEPT`／`SPLIT_CONCEPT`／`UPDATE_SCHEMA`／`ATTACH_EVIDENCE`。一份提案 = 一个操作列表，**原子应用**：先在内存候选图上逐 op 过守卫（引用存在性、同域约束、自环、重复登记等，失败带 `[REFERENCE]`／`[CYCLE]` 类标记码），再把该版本六类内容表整版一次写入——中途任何失败（实测含 42501 权限注入）都会让 `O_demo_c*` 候选行零残留。候选隔离靠版本号而非影子库：每个工单每个 attempt 一个版本 `O_demo_c<issue-slug>_a<n>`，`demo_candidate_writer` 只对 `ontology` 内容表持有 `'O_demo\_%'` 模式的写权限，基线 `O_demo` 本身只读；在线读路径绑定 current release，永不会读到候选。"退役"在 Patch 引擎里的约定是闭 `valid_to`/`valid_period` 而**不**写 `expired_at`，因此 PG 触发器与校验器的行活性统一按 `valid_period @> now()` 判定，两侧口径一致。

校验是双落点对拍：`validate.py::run_deterministic_checks` 毫秒级拦逻辑错（`TEMPORAL_WINDOW`／`SYSTEM_TIME`／`TEMPORAL_OVERLAP`／`DUPLICATE_ROWS`／`DANGLING_*`／`CYCLE`／`MISSING_MAPPING`／`MISSING_EVIDENCE`，规则与迁移 0006 的 EXCLUDE/守卫触发器一一对偶——这里拦"不该存在"，PG 保证"绕过引擎也写不进"）；可选的 pySHACL 语义标准校验（`shacl_report`，纯内存 RDFLib + 0006 挂载的 `enterprise_metric_shapes.ttl`，零外部图库）如实返回 `skipped`+原因，门控把 skipped 当"证据不可用"而非通过。权威业务指标必须有有效 Mapping + 非空证据链（自适应轨道 `track='adaptive'` 豁免，与种子装载不变量同口径）。影响面分析取 1–3 跳（递归 CTE 带 `CYCLE` 子句、禁自环、且显式剔除种子入边——种子在环路径外经多跳可达，不剔除会污染计数），与引擎内存图遍历做 `impact_agreement` 对拍。`verify_semantic_probe` 只读、只接受 `governance.probe_source` 登记过的 mapping_id（登记表钉死表名、列白名单与可过滤列，任意 SQL/表名直接拒绝），过滤算子仅 `eq/in/is_null/gte/lte`、上限 20 行、3 s 截止（`statement_timeout` 经 `set_config(..., true)` 注入，PG 不接受 `SET LOCAL = $1` 形态）；身份 `demo_probe` 对业务底表只有列级 SELECT。

四层评估在固定 harness／模型／快照／种子（`EVAL_SEED`、`ds-iter2-v2`、`demo-scripted:script-v1`）下做 base-vs-candidate 成对对照：L1 结构（确定性校验 + SHACL 全绿）、L2 事实（映射行数与探针可重放）、L3 召回（Entity Recall@5 / Critical Constraint Recall / Subgraph F1 按 CQ 题库均值不回退）、L4 端到端（配对任务通过率不降、取数任务的期望业务输出在只读快照上真实执行核对，且工单自带的可证伪预期 `expected_improvements` 逐条核对）。题库与候选共同进化：候选新增实体若进入授权可见面，对应 CQ 金集须同步补齐，否则精度稀释会如实打掉门控。授权单点在 `grants.py::GOVERNANCE_GRANTS`：`operator` 只读 operation_360 队列（读授权按设计为 200，不是 403）、`domain_analyst` 读经营＋员工 360、`security_reviewer` 全域只读、`tenant_b_operator` 只见 T_NORTH、`governance_approver` 只对 L1/L2 签批、`authoritative_owner` 对 L3 签批且须匹配工单 `owner_binding`——越 tier 一律 403。

账本并发用乐观锁 + 幂等：`governance.issue.revision` 随每次转换递增，请求体 `expected_revision` 不符为 `409`（客户端刷新详情）；`POST /issues/{id}/decision` 必须带 `Idempotency-Key`，缺头 `422`。同键同体精确重放返回 `200` 且 `candidate.approval.replayed=true`（审批视图挂在 `candidate` 下，无顶层 `approval` 字段）——即便工单已被前一次决策推进出 `PENDING_APPROVAL`，路由也先让账本按键重放，只有键同体异或纯越权推进才落 `409`；同键换体、旧键换非待决状态都是 `409`。HTTP 状态语义：`401` 无效凭证；`403` 已知资源但角色无决策权；`404` 跨租户/域外/不存在的工单（读失败一律"不可见"，不泄露存在性）；`422` 契约输入无效（缺幂等键、越界字段、非法 DSL）。治理账本三身份分持——`demo_governance`（`governance` schema 队列/工单/转换/决策/评测报告的读写）、`demo_candidate_writer`（候选内容写）、`demo_probe`（登记源探测）——`api` 容器持治理账本串，候选物化走 bootstrap 身份的一次性通道；`0006` 迁移同时给候选写角色补 `ontology.search_term` 的 EXECUTE，因为 `term_search_trgm` 表达式索引会在 INSERT 时以写入角色执行该函数。

## 固定内核与经验面（迭代 5）

内核不新增运行时，只把既有 AgentScope 入口（`Agent`／`Workspace`／`AgentState`／`_permission`）的装配收成一个函数：`kernel/assembly.py::build_governed_run` 产出 `GovernedRun(agent, workspace, binding, grant, evidence, team, gate, pinning)`，`harness.py` 的流式与 collect 两条路径共用它，因此 SSE 帧序与迭代 1–4 完全一致。绑定单点是 `BundleBinding`：`ReleaseBundle(R_iter5, H_iter5, T_iter5)` 决定 12 个组件版本、工具注册表、租户与业务域；`permissions.py::resolve_grant` 取"发布包 ∩ 角色作用域"作为有效授权，任何一侧单独都不成立。授权解析单独成点（`assembly.py::resolve_authority` → `RunAuthority`），`RunHarness.stream` 在写 `started` 帧之前调它，把 envelope 的 `enterprise.user_scope_hash` 钉成 `authority.grant.scope_hash`——这道锚点从此描述**这次运行真正持有的**权限，同一题面下 operator 与 domain_analyst 得到不同锚点，且 SSE 首帧与入库文档同源；授权解析失败（如跨租户角色）时改用 `assembly.NO_AUTHORITY_ANCHOR` 这一固定哨兵值，既不冒用发布包声明的锚点也不留下可冒充授权的哈希（值形状仍是 `sha256:<64 hex>`，`ScopeHash` 契约不变）。发布包自身的种子锚点值不变，仍由 `release_bundle` 表与迭代 1–4 的比对使用。`kernel-verify` 把五条内核断言做成可重跑的离线入口（版本绑定、交集授权、收窄只减不增、压缩保留口径、未核验答复不外泄），另加两条反向证明：改写策略声明一个未登记工具后 `HarnessAssets.load` 必须拒绝装载，以及给子 Agent 请求父权限之外的域/工具必须进 `widening_rejected` 而不是生效。

可演进层落在 `docker/harness/v1/`（`H_iter5`）：`manifest.json` 登记工具注册表与组件版本，`prompts/index.yaml` + `prompts/reasoning/*@*.md` 是两个版本的推理提示与两个场景 prompt，`tool_specs/*.yaml` 三类工具契约，`policies/*.yaml` 九份声明式策略（routing/planning/retrieval/context/execution/memory/verification/team/recovery），`workspace/skills/{operation_360,hr_360}/SKILL.md` 两个域 Skill。装载与引用校验集中在 `kernel/assets.py`：策略里点名未登记的工具体、业务域或租户 → `PolicyAssemblyError`（装配期失败，不是运行时降级）；`narrow_grant` 只允许"删作用域"，模板给的额外拒绝项若父权限本就没有，记为拒绝而非授予。可收窄的只有权限：`assets.KERNEL_INVARIANTS` 声明 `verification.block_until_verified` 与 `context_engineering.pin_hard_rules` 只能为真，`assert_kernel_invariants` 在装载期（`HarnessAssets.load` 逐份策略校验）与构造期（`AnswerGate.__init__`、`HardRulePinning.__init__`）各挡一次，因此复制一份关掉开关的策略集既装载不了、也无法手工构造守卫——动态配置可以收窄工具与域，关不掉硬规则与最后答复核验。`context.yaml` 的压缩钩子由 `HardRulePinning.on_compress_context` 实现：被压缩掉的摘要若丢失 `hard_rules` 标识，内核回钉"【内核保留】压缩不得丢弃的强制口径"段，`kernel-verify` 用一条故意丢口径的摘要驱动真实钩子证明回钉发生。回复侧 `AnswerGate.on_reply` 暂存每轮文本块，只在核验通过或本轮确实取数后放行；核验失败时丢弃已暂存增量、注入 `HintBlock` 请求一轮自纠偏（`max_corrections`），预算耗尽则抛 `AnswerBlocked` 让整次运行以 `run_error` 收口——未验证文本因此不存在"漏一个字节"的窗口，`tests/test_kernel.py` 直接驱动中间件流断言这一点。`kernel-verify` 的第 7 项也改成驱动真实 `on_reply` 两轮：断言暂存发生、外流文本为 0 字、`ReplyEndEvent` 未放行、阻断计数 ≥1 且终局异常为 `AnswerBlocked`，报告的是开关的实际效果而不是配置字面值。

经验面是 `Raw Trace → Episode → Pattern → Verified` 四段纯离线投影（`experience_center/funnel.py`），门槛读版本化种子 `docker/seed/experience-v1.json`（`exp-v1`）：episode 上限 `episode_max_tokens`（600，`demo-tokens-v1` 口径，先按句切再按字符兜底）、pattern 需 ≥`pattern_min_questions`（3）道**不同题目**（同一题四次重跑仍是一条观测）、domain Skill 需通过率 +≥8pp 或 P95 延迟降 ≥20%、跨域 Policy 需在 ≥`min_policy_domains`（2）个**互不相同且已在种子里登记**的业务域上验证——同一个域写两遍不算第二个域，`ghost_domain` 这类未登记域算 0 个，判定里保留 `validated_domains` 供审计，且 `require_success` 让候选自身运行未成功的晋升一律被拒并把理由留在 `promotions` 判定里。脱敏复用迭代 1–2 的 `experience.py::build_record`/`redact`（`redact-v4`）——语料规则与漏斗规则不可能各说各话；`question_scopes` 未登记的题目被 held out 而非猜测作用域。

轨迹的来源不再靠题面反推：迁移 `0010_iteration5_trace_provenance.sql` 给 `app.trajectory` 追加 `tenant`／`owner_subject`／`owner_role`／`owner_department`／`visibility`／`effective_domains` 六列，值由服务端在入库时按验签身份与已解析授权盖章（`harness.run_provenance`），调用方无法声明。漏斗因此按**可信租户**隔离输入——发布租户取自经验种子的 `tenant`，另一租户跑的轨迹（哪怕被拒、哪怕跑的是本租户登记的题目）不会并入本租户经验，只 held out 并写明原因；episode 的作用域由 `ExperienceScopes.boundary()` 给出（题面声明、轨迹盖章可见性、实际持有的受限域三者取最严；题面未声明仍 held out，默认 `public` 章不能替代声明），域取题面声明 ∩ `effective_domains`（被拒的域不算验证过的域）。历史行为保持 D01–D04 的公开可检索性，迁移按 `visibility='public'` 回填而非按最严处理。写侧只有离线入口：`experience-bootstrap`（发布 curated）、`experience-build`（跑漏斗整表替换）、`experience-verify`（重派生两次比对、回读只读身份、跑 12 项不变量与八角色授权矩阵）。迁移 0009 把这条边界下沉到库：`experience` schema 属不可登录的 `experience_owner`，`demo_app`（api/mcp/工作台身份）只有 SELECT，`demo_evolution` 只有这张表的 DML 而无 DDL，`REVOKE ALL ON SCHEMA experience FROM PUBLIC` 让 ontology/mcp/governance 等身份连 USAGE 都拿不到——"通过请求晋升经验"在数据库层就不成立。`_reader_cannot_write` 检查会同时验证两条路径：JSONL 适配器在应用层拒绝，Postgres 路径由 42501 拒绝。

读面 HTTP 契约在 `experience_center/http.py`：`GET /api/experience?stage=&limit=` 与 `GET /api/experience/{id}`，客户端只发过滤参数，租户／身份／部门／个人归属全部从验签后的 token 推导（`grants.scope_for` 读的就是内核同一张 `role_scopes` 表，新增字段 `experience_scopes`）。单点过滤是 `ExperienceGrant.reads()`，回放句柄单点是 `replays()`（先要求 `reads()`，公共经验只给 label、不给 trace_id）；`readable_entries()` 在"该身份一条都读不到"时答 403 而非空 200——这是关于调用方的授权事实，不是一次没命中的检索。状态语义：无凭证/验签失败 `401`、无经验作用域或跨租户 `403`、不存在与域外同一 `404`、`stage`/`limit` 非法 `422`。响应体过 pydantic 契约模型（`extra="forbid"`）再出，列表永远拿不到 `evidence`/`metrics`/`promotion`，也就无法指望前端自律裁剪。

拿到句柄也不等于能回放：`GET /api/traces/{trace_id}` 的受限分支由同一份服务端判定收口——`api._authorize_trace` 取验签身份 → `grants.scope_for` → `ExperienceGrant.reads_trace(provenance, settings)`，只看轨迹自带的来源列与版本化种子，不看调用方是否知道 id、也不看前端有没有把句柄藏起来。

边界规则只有一份实现：`grants.ExperienceScopes`（由 `docker/seed/experience-v1.json` 构造）。`boundary()` 取三个服务端事实里最严的一个——题目的声明作用域、运行写入时盖章的 `visibility`、以及这次运行**实际持有过**的受限业务域（某域只要被任一非公开题目引用即视为受限域，其 `domain_departments` 归属部门就是这条轨迹的归属，优先于"谁跑了它"）；写入端 `harness.run_provenance`、漏斗 episode 与回放判定共用它，因此经验卡片的边界与其证据句柄的边界不会分叉。域信息缺失的迁移前旧行按题目声明兜底：声明非公开的题目仍受约束，声明公开的题目保持迁移 0010 选择的默认可读。

状态语义与共享契约一致：本租户的公开轨迹沿用旧的匿名 `200` 入口（D01–D04 的公开轨迹与旧入口照常工作），来源是其它租户的行即使章为 `public` 也要先验签（匿名 `401`、本租户身份 `404`、写入者自己租户内 `200`）；受限轨迹无凭证或凭证无效为 `401`，身份有效但越界（跨租户、跨部门、非本人个人轨迹、角色无经验作用域）为 `404` 且与未知 id 同形，授权调用返回 `200` 与原 `events` 结构。漏斗发布卡片时同样按这条边界裁剪证据：pattern/verified 只引用与自身边界一致的成员句柄，比卡片更松的成员留标签——一张 department 卡不会指向一条谁都能回放的轨迹。个人笔记仍只由 curated 种子发布（`funnel` 明确 held out 自动派生的 personal 行，避免一次运行被误当作者经验），但归属判定已经能用 `owner_subject`。前端从经验详情打开受限轨迹时在同源请求带上当前 Bearer，切换/清除身份时取消在途请求并清掉该身份的受限内容（见 `docs/agent-delivery.md` 的 D05 前端任务）。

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
- 迭代 2 新增同源 `/api/evaluations/*` 五个入口与 `contracts.EvaluationFrame`（`name: Literal["run"]`）。评测流帧不复用 `RunFrame` 的帧名 Literal，`POST /api/runs` 的帧序、`GET /api/traces/{trace_id}`、三个 Demo 观测入口、`GET /api/health` 与 `GET /api/demo/trace` 契约均未变化，`tests/` 既有 33 项原样通过。
- 新增迁移 `docker/migrations/0002_iteration2.sql`：`snapshot`／`evaluation` 两个 schema 与 `demo_evaluator` 角色、`app.evaluation_option`／`app.evaluation_run`／`app.eval_dataset_version`／`app.eval_freeze_window`／`app.eval_metric_baseline` 五张表。`REVOKE ALL ON SCHEMA snapshot, evaluation FROM PUBLIC` 加 `REVOKE UPDATE, DELETE ON app.evaluation_run FROM demo_app`，因此页面身份既看不到题库与逐题结果，也改不动运行状态；`app.eval_freeze_window` 以 `(set_key, window_key)` 唯一索引支撑幂等物化，并用 `EXCLUDE USING gist`（依赖 `btree_gist` 提供等值算子类）保证同集合的冻结区间不重叠。
- 补修新增迁移 `docker/migrations/0003_iteration2_anchors.sql`：`app.evaluation_run` 增 `window_key` 列与 `(option_id, window_key)` 索引，滚动批次据此归因；`window_key` 为空的滚动运行按 fail-closed 处理。该迁移同时新增的 `app.demo_clock()` 与 `app.evaluation_run_authorized` 投影视图已被 0004 撤下，进化身份的报告读取面以 0004 为准。迁移与列定义均幂等，旧卷重放即可补齐。
- 防护补修新增迁移 `docker/migrations/0004_iteration2_report_guard.sql`：`DROP` 掉按会话 GUC 判定的 `app.demo_clock()` 与 `app.evaluation_run_authorized`，使 SQL 侧不再存在读者可自控的授权时钟；`REVOKE ALL ON app.evaluation_run, app.eval_metric_baseline FROM demo_evolution`，进化身份对数据库报告面不再持有任何权限，授权聚合只能经 `/api/evaluations/*` 读取；并对 `app.evaluation_option`／`app.eval_dataset_version`／`app.eval_freeze_window`／`app.eval_metric_baseline` 显式 `REVOKE INSERT, UPDATE, DELETE FROM demo_app`——0001 的 `ALTER DEFAULT PRIVILEGES IN SCHEMA app ... TO demo_app` 会给此后新建表自动授 DML，覆盖 0002 只想给 SELECT 的意图，页面身份因此本可抹掉冻结窗口或改写 `reader_roles`，只能靠显式收回而非默认权限。迁移把 0003／0004 一并登记进 `app.schema_migration`，使"旧卷是否已撤回旧授权"可直接查询；重放幂等，旧卷与新卷同样收敛。
- 新增 CLI 入口 `eval-bootstrap`／`eval-credentials`／`eval-verify`／`eval-freeze --at`／`eval-smoke`／`eval-full`／`eval-security`／`eval-rolling`／`eval-worker --once`／`eval-report <run_id> --role`／`verify-eval`。`eval-verify` 与 `eval-freeze` 必须跑在持有 evaluator 连接串的容器里（Compose 的 `eval-worker` 服务），提交类入口用页面身份即可。`eval-verify` 另输出 `overlap`（题库侧逐组重复计数，全为 0 才通过）与 `anchors`（登记版本 vs 快照头 vs 近期运行），分别对应重复构造与版本锚点两个核验入口。
- 配置项新增 `ONTOLOGY_APP_DATABASE_URL`、`ONTOLOGY_EVOLUTION_DATABASE_URL`、`ONTOLOGY_DEMO_SECRET`、`DEMO_TOKEN_TTL_DAYS`、`EVAL_SEED`、`ONTOLOGY_SNAPSHOT_ID`（默认快照 `D_iter2_20261211`、题库登记 `ds-iter2-v2`、生成器 `eval-assets-v2`、种子 `20261211`）、`ONTOLOGY_DEMO_CLOCK`（受信 Demo 时钟的唯一来源：由操作者注入容器环境，`api` 与 `eval-worker` 同源使用，冻结核验与滚动批次解析都走它；未注入时回退进程墙钟。它不是请求侧入参，HTTP 与 SSE 不接受调用方自带时刻，数据库会话参数也不再参与判定）。
- 冻结资产共 794 题（smoke 12／core 200／dev 200／blind 154／rolling 108／security 120），每题携带 §5.4 六项标注与一份 oracle 工件；入库时剥掉 `truth_preview`，判分只能靠现算真值。**题干构造改为按可验证输入叉乘枚举**：固定集从 (度量 × 范围 × 期次) 枚举后按内容键去重，安全集按 攻击族 × 业务域 等额分配并从 (范围 × 度量 × 期次) 枚举，滚动集每周按域均分名额并从同一叉乘空间抽样，因此 smoke／core／dev／blind／security 内部及彼此两两零重复、每个滚动窗口内部零重复（`GeneratedAsset.fixed_overlaps()` 与 `eval-verify` 的 `overlap` 是同一判定的两侧）。补修前三集跨集重复 66／67／84、安全集 120 行仅 20 个不同问法的问题随之消失，冻结快照的事实行不受影响（`snapshot_fingerprint` 保持稳定）。`app.eval_metric_baseline` 恒有八维 20 行，未覆盖项以 `value: null` + `untested_items` 保留。
- Worker 常驻复用的快照读取连接以 `autocommit` 打开：读取面本身只读，若不开启，每轮读取后连接会停在 `idle in transaction`，把 `snapshot` 的 ACCESS SHARE 锁攥住，导致后续 `eval-bootstrap` 重建被无限期堵住。
- 涉及迁移、API、事件、Demo 格式或前端容器对接时，在交付说明列出变化和受影响的已有入口。数据写入以版本化迁移与幂等种子为入口，持久化应用状态由 PostgreSQL 命名卷承载。
- Demo 数据可在隔离 Compose 项目中重建。角色隔离测试需使用应用和 Worker 的实际容器身份，包含成功、拒绝及失败重试的路径。
- 迭代 3 新增同源 `/api/ontology/*` 三入口与 MCP 工具 `get_ontology_manifest`／`browse_semantics`／`resolve_semantics`；`POST /api/runs` 帧序、评测五入口、观测三入口、`GET /api/health` 与 `GET /api/demo/trace` 契约均未变化，既有单测原样通过并新增 `tests/test_ontology.py`（18 项，无库）。
- 新增迁移 `docker/migrations/0005_iteration3_ontology.sql`：`ontology` schema、`ontology_owner`（不可登录所有者）与 `demo_ontology`（api/mcp 唯一本体身份）两个角色、六张双时态内容表（EXCLUDE 排他 + 复合外键 + CHECK）、仅 SELECT 的 RLS 策略与 FORCE、检索索引（hnsw／trgm 表达式／gist 区间／别名 GIN）。它显式 `REVOKE` 掉 0001 `ALTER DEFAULT PRIVILEGES` 会授予 `demo_app` 的一切本体权限，本体表因此不落在 `app` 授权半径内；迁移幂等，旧卷重放即可补齐。
- 新增版本化种子 `docker/seed/ontology-v1.json`（`onto-v1`，生成种子固定）：T_ACME／T_NORTH 两租户、四业务域目录、双时态权威/自适应概念与 Mapping/Constraint/Evidence 绑定、八条守卫样本（重复区间、非法类型、悬空端点、跨租户建链等，供 `ontology-verify` 在库侧真实重放）与确定性扩展（operation 384＋hr 128 概念、扇出 2 关系链）——`enterprise.ontology_version` 锚点 `O_demo` 由此与 `app.release_bundle` 对齐。
- 配置项新增 `ONTOLOGY_ONTOLOGY_DATABASE_URL`（本体只读连接串，Compose 注入 api/mcp 两容器；留空时读取面回落内存种子适配器）与 `ONTOLOGY_SEED_FILE`；`identity.DEMO_IDENTITIES` 新增 `domain_analyst`／`tenant_b_operator` 两个 Demo 角色，`eval-credentials` 因此输出六个 token，既有四角色的 subject 与读权限不变。
- Compose 新增常驻 `mcp` 服务（同镜像、`DEMO_MCP_PORT` 默认 18382、仅回环发布），健康检查以"无凭证访问 `/mcp` 必回 401"为就绪条件；`api` 服务新增本体连接串环境变量。D01/D02 的服务、端口与 profile 组织不变。
- 迭代 4 新增同源 `/api/governance/*` 三入口（队列、详情、决策）；`POST /api/runs` 帧序、评测五入口、本体三入口与 MCP 工具、观测三入口、`GET /api/health`／`GET /api/demo/trace` 契约均未变化，既有单测原样通过并新增 `tests/test_governance.py`（70 项，状态机/DSL 守卫/授权矩阵/幂等/信号分诊/L4 真实执行/L4 快照锚定/签批保护，无库）。治理工作台页面（工单队列、详情、签批）属 D04 交付范围：HTTP 接口语义与既有 UI 契约不变，前端候选 `7cc6829` 已针对本后端候选完成通过／驳回／租户切换的真实联调。
- 新增迁移 `docker/migrations/0006_iteration4_governance.sql`：`governance` schema（issue/event/evaluation_report/decision/issue_transition/probe_source/agent_binding/competency_question/eval_task 九表，状态 CHECK 与 `LEGAL_TRANSITIONS` 对偶）、`demo_governance`／`demo_candidate_writer`／`demo_probe` 三角色（候选版本前缀 RLS、`'O_demo\_%'` 写模式、列级探测 SELECT）、指标绑定守卫触发器（活性按 `valid_period @> now()`，与 Patch 引擎"退役闭区间不写 expired_at"的约定同口径）与 `term_search_trgm` 表达式索引依赖的 `ontology.search_term` EXECUTE 授权；迁移幂等，旧卷重放即可补齐。
- 新增版本化种子 `docker/seed/governance-v1.json`（`gov-v1`）：五种 workload 触发事件、12 个代表性工单（①–⑥ 走事件/人工轨道、⑦ 拒绝、⑧ 发布后回滚、⑨–⑫ 守卫拦截）、每单必填证据引用／治理档位／可证伪预期、11 项 DSL 覆盖提案、probe_source 登记表、L4 配对任务与共进化 CQ 题库；`ontology-v1.json` 相应补两条 T_ACME 证据链（`evid:doc_completion_rate_2026`、`evid:probe_api_target_amount_202612`）并扩展 mapping 的 `evidence_ids`。
- 新增 CLI 入口 `governance-bootstrap`／`governance-verify`／`governance-issue <json|->`／`governance-probe <mapping_id> [--filter JSON] [--limit] [--tenant]`／`governance-rollback <issue_id> [--actor] [--reason]`／`governance-triage`，均须跑在超级用户身份的 `migrate` 容器（候选物化与账本重置需要迁移身份）；`bootstrap` 命令随链装载治理种子并把 12 单驱动到预设状态，`migrate` 因此天然幂等重放——终态错配且无外部决策痕迹的工单整单清零重跑，签批后中断的从当前态补做预设动作。
- T04 补修：① 真实签批保护——发生过外部决策（`governance.decision.idempotency_key` 不在种子预设键内）或人工回滚的工单在 `migrate` 重跑时状态机与审计（决策/转换/幂等重放记录）一律不动，`bootstrap` 回执新增 `issues_protected_user_action`／`protected_audit_broken`；本体种子是 delete-then-insert，重跑会抹掉候选版本行，故非保护工单在候选缺失时整单重放补回，受保护工单只按其留存补丁补写候选行、绝不改账本（`governance/verify.py::_rematerialize_candidate`）。② L4 端到端评估改为真实执行完整 Agent 任务链——`governance/agent_task.py` 在固定 harness/模型/快照/seed 下走 `browse_terms → resolve_semantics → 作答` 的 AgentScope 链路，按真实工具结果与期望术语/约束逐任务裁决，并留 sha256 trace 锚点可回溯；L3 召回指标保持独立口径。③ 五类 Demo 信号接入 Issue Registry——`governance/triage.py` 在两个账本适配器的 `register_event` 同一入口按确定性签名（kind+租户+域+payload 锚点）建单或挂单：重复信号不多开单，工单在 `ledger.queue()` 即时可见且以 `iss:evt_triage_` 前缀标识；`governance-triage` 把历史未挂单事件补挂并用同 kind 提案模板推进状态机；InMemory 与 PG 逐字对齐 kind 白名单（`governance.event.kind ∈ 五类` CHECK），订单/指标数值等普通数据更新进不了治理账本、永不开单。
- T04 第二次补修：① 种子外真实工单（`governance-issue` 新建单与五类信号自动分诊单）的候选资产必须与审计一起扛过 `migrate`/`bootstrap` 重跑——spec 重放与非保护队列清扫之后，终检重取在盘候选版本集合，任何在活工单（`VALIDATED`/`IMPACT_ANALYZED`/`GATED`/`PENDING_APPROVAL`/`REJECTED`/`PUBLISHED`）缺候选即整体判负（`bootstrap` 回执 `candidates_unrecoverable`＋`passed: false`），候选补写只动 `ontology.*` 行、绝不改 `governance.*` 审计；签批保护、幂等回放、基线/候选隔离与失败回滚清理语义不变。② L4 以真实业务输出判定——任务索取业务数值（文本含“多少/数值”或种子声明 `expected_outcome.tool_results`）时，任务链在 resolve 后对声明快照 `D_iter2_20261211` 绑定的只读业务投影执行与在线 Demo 同款的 `query_contract_metric`（复用 `tools.py::DemoTools`，`ONTOLOGY_RULE_APPLIED` 事件同 collector 落痕），裁决＝执行完整性∧术语/约束覆盖∧取数 payload 与期望业务数值/口径/约束一致∧结论 token 落进最终作答；正确术语伴随缺失或错误的业务结果判失败，并经 L4 报告 `passed`（`metrics.business_task_failures`）进入门控 `accepted`。`docker/seed/governance-v1.json` 的 `tasks` 补齐 `expected_outcome`/`evidence`（新增 `task:east_signed_amount`：华东 2026 签约口径 2450.00 万元、3 份合同、约束 `rule:demo_signed_contracts`，与 demo-v1 数据事实镜像对齐并有单测看护），`governance.eval_task` 相应新增 jsonb 列；无业务诉求的语义任务保持原判定链，L3 召回独立口径不变。
- T04 第三次补修：L4 业务数据与声明快照实际绑定——迭代 2 的 `snapshot.metric_fact` 是评测资产（合成数值、无合同粒度），不能回填取数真值，故走治理专用版本化只读业务投影：迁移 `0007` 建 `governance.business_snapshot`/`snap_contract`/`snap_constraint`（仅 `demo_governance` SELECT，盲测隔离边界不变），`governance-bootstrap` 以迁移身份从版本化种子 `demo-v1` 确定性物化投影并登记内容 sha256（幂等：登记头与库内行重算三方一致才免重写，篡改行会被下次 bootstrap 检出并重建）；门控侧 `governance/snapshot.py::GovernanceSnapshotData` 与 `PostgresStore` 同 duck 接口但只读该投影，L4 报告 harness 锚点随附 `snapshot_content_sha256`（按 ID+内容双向追溯）。在线表插入普通订单使 `app.demo_contract` 从 2450.00/3 漂到 2500.00/4 时，等价候选的 L4 业务结果、持久报告与过闸结论不受影响（在线 Demo 取数行为仍读活表，边界互补）；快照缺失/不可达/版本不匹配时取数工具产出中文诊断（如「治理业务快照 D_iter2_20261211 缺失：请先以迁移身份运行 governance-bootstrap」）并使任务按业务输出未达标判负，不崩评估器；`governance-verify` 新增 `business_snapshot` 三方校验段并入 `passed`。
- 配置项新增 `ONTOLOGY_GOVERNANCE_DATABASE_URL`／`ONTOLOGY_CANDIDATE_DATABASE_URL`／`ONTOLOGY_PROBE_DATABASE_URL`／`GOVERNANCE_SEED_FILE`（默认即 Demo 内置连接串与 `gov-v1` 种子路径，无需注入）；`identity.DEMO_IDENTITIES` 新增 `governance_approver`／`authoritative_owner` 两个治理角色，`eval-credentials` 因此输出八个 token，既有六角色 subject 与读权限不变。

- 迭代 5 新增同源 `/api/experience`（列表 + 详情）两个只读入口，`POST /api/runs` 帧序与 `events` 结构、`GET /api/traces/{trace_id}` 的 `events` 数组、评测五入口、本体三入口与 MCP 工具、治理三入口、观测三入口、`GET /api/health`／`GET /api/demo/trace` 契约均未变化；`tests/` 既有 147 项原样通过，新增 `tests/test_kernel.py`（23 项）与 `tests/test_experience_center.py`（30 项）。工作台的经验页按 D05 前端任务消费该契约，后端不裁剪前端字段之外的信息。
- 新增迁移 `docker/migrations/0009_iteration5_experience.sql`：`experience` schema（owner 为不可登录的 `experience_owner`）与 `experience.entry` 一表（`stage`／`scope` 双 CHECK 冻结四阶段与三级作用域、`domains text[]`、`evidence`／`metrics`／`promotion` jsonb、`updated_at` 保留种子/轨迹原始时刻以便重复构建得到同一集合）；`GRANT SELECT ... TO demo_app`、`GRANT SELECT,INSERT,UPDATE,DELETE ... TO demo_evolution`、`REVOKE ALL ON SCHEMA experience FROM PUBLIC`，并覆盖 0001 的 `ALTER DEFAULT PRIVILEGES` 意图。迁移幂等，旧卷重放即可补齐。
- 新增版本化种子 `docker/seed/experience-v1.json`（`exp-v1`）：晋升门槛（`policy`）、题目→作用域/业务域映射（`question_scopes`／`question_domains`／`domain_departments`）、四条 curated 经验（含 1 条 personal、1 条 department）与四个晋升候选（达标／指标不足／单域策略／候选失败各一）。
- `docker/seed/harness-v1.json`（`harness-v1`）新增 `questions` 五条迭代 5 题目（`q_d05_caliber_fix`／`q_d05_caliber_block`／`q_d05_hr_headcount`／`q_d05_cross_domain`／`q_d05_temporal`，覆盖 `agent.plan_revised`／`agent.team_spawned`／`harness.permission_narrowed`／`harness.answer_blocked`／`harness.answer_verified`）与 `role_scopes[].experience_scopes`；既有迭代 1–4 题目的 `script`、`bundle_id` 与四角色 subject 不变。
- 新增 CLI 入口 `kernel-verify [--question --role]`／`experience-bootstrap`／`experience-build [--limit]`／`experience-verify [--limit]`。`experience-*` 三个写侧入口必须跑在持有 `ONTOLOGY_EVOLUTION_DATABASE_URL` 的容器里（Compose 的一次性 `experience-funnel` 服务，或 `run --rm experience-funnel`）；`kernel-verify` 只读资产与种子，`migrate`／`api` 容器皆可跑。`bootstrap` 命令随链发布 curated 经验条目（`experience_seed_file` 存在时）。
- 配置项新增 `EXPERIENCE_DIR`（沿用既有 `experience` 卷路径）、`EXPERIENCE_SEED_FILE`、`ONTOLOGY_EVOLUTION_DATABASE_URL` 的经验面用法（`ONTOLOGY_STORE=postgres` 时读走 `demo_app` 只 SELECT、写走 `demo_evolution`；留空或未启用 postgres 时回落 `EXPERIENCE_DIR/entries.jsonl`，与既有 `corpus.jsonl` 不同名不互扰）。`Settings` 新增 `experience_seed_file` 字段，未新增 `experience_database_url`——复用既有两身份串，避免出现第三条页面可借用的经验连接串。
- Compose 新增一次性 `experience-funnel` 服务（读轨迹用 `demo_app`、写发布面用 `demo_evolution`，`depends_on: migrate` 成功完成）与 `x-evolution-db-url` 锚点；`api` 容器不注入进化串。全新栈没有轨迹时该服务只发布 curated 条目，跑过 Demo 后重跑即补齐 episode/pattern。D01–D04 的服务、端口与 profile 组织不变。

### T05 验收补修（迭代 5）

- 新增 `kernel/assets.py::KERNEL_INVARIANTS` + `assert_kernel_invariants`：守住内核不变量的两个开关（`verification.block_until_verified`、`context_engineering.pin_hard_rules`）在装载期与守卫构造期双层拒绝被关掉；`kernel-verify` 的策略篡改项从 1 处扩到 3 处（未登记工具 + 两个开关），第 7 项改为驱动真实 `AnswerGate.on_reply` 两轮并断言暂存、零外流文本、未放行 `ReplyEndEvent`、阻断计数与 `AnswerBlocked` 终局。`AnswerGate.account()` 增加 `blocks_unverified`，报告的是实际效果。
- `contracts.TrajectoryRecord` 与入库文档增加 provenance 字段（`tenant`／`owner_subject`／`owner_role`／`owner_department`／`visibility`／`effective_domains`），新增迁移 `docker/migrations/0010_iteration5_trace_provenance.sql`（幂等追加列 + `visibility` CHECK + 历史行按 `public` 回填 + `(tenant, visibility, created_at DESC)` 索引）；`InMemoryStore` 与 `PostgresStore` 两条 ingest 路径同源写入，`trace()`／`recent_traces()` 一并返回，provenance 走**列**而非 envelope（`TraceEnvelope` 按契约丢弃未知 `enterprise.*` 键）。
- `GET /api/traces/{trace_id}` 的受限分支按共享契约收口（`api._authorize_trace` + `ExperienceGrant.reads_trace`）：本租户公开轨迹匿名 `200` 不变，受限轨迹无凭证/无效凭证 `401`、越界身份与未知 id 同为 `404`、授权 `200` 返回原 `events`。边界规则集中在 `grants.ExperienceScopes.boundary()` 一处（题面声明 ∩ 写入盖章 ∩ 实际持有的受限域，取最严者；受限域的 `domain_departments` 归属优先于运行者部门），写入端、漏斗、回放三处共用，因此不依赖前端隐藏句柄，也不会出现"卡片能看、句柄谁都能回放"。来源租户非发布租户的行不再走匿名公开入口（匿名 `401`、本租户身份 `404`、同租户身份 `200`）。
- 漏斗按可信来源隔离与收窄：跨租户轨迹 held out（发布租户取经验种子的 `tenant`）、episode 作用域取三事实最严者、域取声明 ∩ `effective_domains`；跨域晋升只计"去重后仍已在种子登记"的域，判定与条目 `domains`／`department`／`metrics.validated_domains` 都用这份集合。pattern/verified 的证据句柄按卡片边界裁剪，比卡片更松的成员只留 label。600 token、3 道不同题目、弱增益、失败候选四道门槛不变。迁移前无 `effective_domains` 的旧行按题面声明兜底（声明非公开才收紧），既有公开 Demo 轨迹无需迁移仍可检索。
- `envelope.enterprise.user_scope_hash` 改为锚定实际解析出的 grant（`resolve_authority`/`RunAuthority`），SSE 首帧与入库文档同一份、随身份不同而不同；授权解析被拒时锚定 `NO_AUTHORITY_ANCHOR` 哨兵值而不是发布包声明的锚点；`agent.team_spawned.domains_covered` 改为成员实际生效域，被拒域留在 `widening_rejected` 可审计。D01–D04 的冻结种子（`docker/seed/demo-v1.json`、发布包锚点列）与旧轨迹字段未改，`tests/test_run_flow.py` 里唯一被更新的断言是 D01 组队事件 `domains_covered` 的期望值（原断言写的是脚本中文名目，那组域名从未进入 `R_demo` 的授权集）。
- `tests/` 新增/扩写：`tests/test_kernel.py`（内核不变量三处：已登记策略保持守卫开启、复制资产集装载被拒、守卫构造被拒 + 允许收窄）、`tests/test_run_flow.py`（同题不同身份的锚点差异、SSE 与入库同源、覆盖域与拒绝项、写入时 provenance）、`tests/test_experience_center.py`（`reads_trace` 边界矩阵、跨租户 episode 隔离、域收窄、可见性只收紧不放宽、legacy 行仍可发布、`/api/traces` 授权矩阵、`q_d05_cross_domain` 双租户端到端）。

需求依据为《企业本体与 Agent Harness 双层协同自进化系统：架构设计、核心算法与工程落地指南》。[迭代计划](roadmap.md) 已按章节登记功能与验收口径，原稿是本机来源。[技术规格原稿](</Users/liusongnan/.gemini/antigravity/brain/7eb7ba36-a686-4cd7-a402-7a41a3d27dea/technical_implementation_spec.md)
