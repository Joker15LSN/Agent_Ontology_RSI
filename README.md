# Agent Ontology RSI

企业本体与 Agent Harness 双层协同进化项目。线上执行面在会话启动时绑定 `ReleaseBundle(O, H, M)`，执行只读查询并发出结构化轨迹。离线进化面消费轨迹、诊断问题、生成候选变更，经确定性校验、评测和审批后，由版本中心管理发布、灰度与回滚。

迭代 1 在 Docker Compose 骨架上接入了真实 AgentScope 2.0.13 执行链路：项目自带的确定性脚本模型驱动 `Agent.reply_stream`，六个 Demo 工具通过 `RuntimeData` 接口读取经营本体与合同数据，八个语义事件写入按分区存储的 PostgreSQL 轨迹，SSE 把运行过程推给工作台。默认环境不依赖任何外部模型或模型密钥。

[系统架构图](docs/architecture.svg) · [架构与契约](docs/architecture.md) · [迭代 8 启动与验收](#持久化调度与四域演示迭代-8)

## 本地运行

```bash
docker compose up --build -d --wait
```

工作台地址为 [http://127.0.0.1:8080](http://127.0.0.1:8080)。`db` 首次启动时初始化 PostgreSQL 扩展和 Demo 角色，一次性任务 `migrate` 应用 `docker/migrations/*.sql` 并加载幂等种子 `docker/seed/demo-v1.json`，`api` 等待该任务成功后才启动。迭代 2 另有一次性 `eval-bootstrap`（以超级用户物化冻结快照与题库）与常驻 `eval-worker`（唯一持有 evaluator 连接串的独立评测容器，不对外提供端口）；`api` 不依赖 `eval-bootstrap`，评测资产缺失时工作台仍照常启动。迭代 3 增加常驻 `mcp`（FastMCP Streamable HTTP 网关，唯一与 `api` 并列持有本体只读连接串的容器，仅按 `DEMO_MCP_PORT` 发布到本机回环）与 `migrate` 内的本体种子装载步骤。迭代 4 把治理种子并入同一条 `migrate` 链：`bootstrap` 随后装载 `gov-v1` 并把 12 个 Demo 工单驱动到预设状态（队列日志段以 `"passed": true` 收口；现场发生过真实签批/回滚的工单在重跑时受保护，状态、决策审计与候选版本行不被种子预设覆盖；种子外真实工单——`governance-issue` 新建单与信号分诊单——的候选版本行同样在重跑后按其留存补丁自动补回（`bootstrap` 回执 `nonseed_candidates_rematerialized`），任何在活工单补不回候选即 `passed: false`，不允许候选蒸发还报成功），五类信号经 `register_event` 即分诊建单，`governance-triage` 为历史未挂单信号补挂，治理三身份（`demo_governance`／`demo_candidate_writer`／`demo_probe`）由迁移 0006 建好，仍不新增常驻服务。数据卷随 Compose 项目隔离，`docker compose down` 停止并移除服务容器但保留数据卷。

启用观测 profile（Collector + Tempo + Langfuse v3 自托管栈）：

```bash
ONTOLOGY_OBSERVABILITY=on DEMO_PORT=18080 \
  docker compose -p ontology-d01 --profile observability up --build -d --wait
```

`observability` profile 新增 `s3`（RustFS 1.0.0，命名卷持久化）、一次性 `s3-init`（用 S3 API 建 `langfuse` 桶）、`langfuse-postgres`、`langfuse-redis`、`langfuse-clickhouse`、`langfuse-worker`、`langfuse-web`，默认环境仍不启动它们。Langfuse 界面为 `http://127.0.0.1:${DEMO_LANGFUSE_PORT:-3001}`（账号 `demo@ontology.local` / `ontology_demo_pw`，仅本 Demo 隔离凭据）。候选镜像名带 Compose 项目名（`ontology-rsi-api:<项目名>`），并行任务不再互相覆盖同名镜像。

观测服务不阻塞基础 Demo：导出失败只落盘补偿队列，不影响运行结果。重新构建并替换 `api` 后，若 `/api` 返回 `502`，执行 `docker compose -p <项目名> restart web` 让 Nginx 重新解析上游地址。

## 提交一次运行

`POST /api/runs` 在同一条响应里返回 SSE 帧，帧序固定为 `started` → 交错的 `text_delta`／`semantic_event` → 唯一的结束帧。接口入参、事件次序与失败行为集中在 [docs/architecture.md](docs/architecture.md) 记录。

```bash
curl -N -s -X POST localhost:18080/api/runs \
  -H 'content-type: application/json' -d '{"question_id":"q_east_2026_signed"}'
```

可见结果依次为 `event: started`（携带全部 `enterprise.*` 版本锚点）、若干 `event: text_delta` 与 `event: semantic_event`、`event: done`（携带 `trace_id`）。异常路径以 `event: run_error` 结束且不出现 `done`。

## 评测入口（迭代 2）

评测身份只从 `Authorization: Bearer <Demo 凭证>` 推导，请求体里的角色一律不读。四类 Demo 角色由 `eval-credentials` 现场签发（HS256，密钥为 `ONTOLOGY_DEMO_SECRET`，默认有效期 180 天，同一输入得到同一 token）：

```bash
DEMO_PORT=18172 docker compose -p ontology-d02-backend run -T --rm --no-deps api \
  .venv/bin/ontology-rsi eval-credentials
```

| 角色 | subject | 可发起 | 可读取 |
| --- | --- | --- | --- |
| `operator` | `demo-operator` | `opt-smoke`、`opt-rolling` | 自己发起的运行，以及 `opt-smoke` 的汇总 |
| `evaluator` | `demo-evaluator` | 四个入口全部 | 四个入口的汇总 |
| `security_reviewer` | `demo-security-reviewer` | `opt-smoke`、`opt-security` | 自己发起的运行，以及 `opt-security` 的汇总 |
| `evolution` | `demo-evolution-svc` | 无 | 仅 `opt-rolling` 的汇总（读不到逐题结果；冻结期内该批按 `404` 隐藏，解冻后恢复） |

读取规则是"发起者本人 或 角色在该入口的 `reader_roles` 内"，两者都不满足时按不存在处理（`404`，不区分无权与不存在）。进化身份读授权聚合的正式入口**只有上面这五个同源 HTTP 接口**：`demo_evolution` 数据库角色对 `app.evaluation_run`、`app.eval_metric_baseline` 与 `app.eval_freeze_window` 都不持有任何权限（迁移 0004 撤回了 0002/0003 遗留的旧授权），因此授权判定没有数据库旁路，也不存在读者能自行改写时刻的 SQL 侧判定。

题库共 794 行、五个集合：Core 200／Dev 200／Blind 154（固定集合计 554）、Rolling Online 108、Security & Governance 120，外加 12 题冒烟。`app.evaluation_option` 只登记四个入口：`opt-smoke`、`opt-full-554`（固定全量三种子）、`opt-rolling`（当前冻结批次 2026-W49，36 题）、`opt-security`。

HTTP 侧同源五个入口，返回的都是汇总，不含题干、oracle 与逐题判定：

```bash
TOKEN=$(DEMO_PORT=18172 docker compose -p ontology-d02-backend run -T --rm --no-deps api \
  .venv/bin/ontology-rsi eval-credentials | python3 -c "import json,sys;print([r['token'] for r in json.load(sys.stdin) if r['role']=='evaluator'][0])")
curl -s localhost:18172/api/evaluations/options -H "Authorization: Bearer $TOKEN"
RUN=$(curl -s -X POST localhost:18172/api/evaluations/runs -H "Authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' -d '{"option_id":"opt-smoke"}' | python3 -c "import json,sys;print(json.load(sys.stdin)['id'])")
curl -sN localhost:18172/api/evaluations/runs/$RUN/events -H "Authorization: Bearer $TOKEN"   # 进度帧 + 一个终态帧
curl -s localhost:18172/api/evaluations/runs/$RUN -H "Authorization: Bearer $TOKEN"           # 断线后回读同一份汇总
```

无凭证或凭证无效为 `401`，角色无权发起该入口为 `403`，未知入口 id 与无权读取的运行 id 均为 `404`。

跑一轮完整评测（提交在 `api` 容器，核验与 Worker 在 `eval-worker` 容器，因为只有后者持有 evaluator 连接串）：

```bash
P=ontology-d02-backend
docker compose -p $P exec -T db psql -U demo_evaluator -d ontology_demo -tAc 'SELECT 1'   # 库已就绪
docker compose -p $P run -T --rm --no-deps eval-worker .venv/bin/ontology-rsi eval-verify
docker compose -p $P run -T --rm --no-deps eval-worker .venv/bin/ontology-rsi eval-freeze --at 2026-12-08T12:00:00+00:00
docker compose -p $P run -T --rm --no-deps api .venv/bin/ontology-rsi eval-smoke
docker compose -p $P run -T --rm --no-deps api .venv/bin/ontology-rsi eval-full
docker compose -p $P run -T --rm --no-deps api .venv/bin/ontology-rsi eval-security
ONTOLOGY_DEMO_CLOCK=2026-12-08T12:00:00Z docker compose -p $P run -T --rm --no-deps api .venv/bin/ontology-rsi eval-rolling
docker compose -p $P run -T --rm --no-deps api .venv/bin/ontology-rsi eval-report <run_id>
```

预期可见结果：`eval-verify` 输出 `"passed": true`，含快照指纹（`stored_fingerprint` 与 `recomputed_fingerprint` 相等）、`read_only.denied: true`、各集合题数与 `isolation_leaks: []`；`overlap.overlap` 每项为 0（`smoke/self`、`core/self`、`dev/self`、`blind/self`、`security/self`、`rolling@<周>/self` 与固定集两两跨集），这是题库侧重复构造的核验入口；`anchors.registration_coherent: true` 且 `recent_runs` 里 `ds-iter2-v2` 的运行 `matches_registration`／`matches_snapshot_head` 皆为 `true`（补修前的 `ds-iter2-v1` 运行标为 `legacy`，不参与判定），这是版本锚点的对照入口；`evolution_base_denied: true` 与 `evolution_report_denied: true` 表示进化数据库角色对宽表和报告附表都已无读取权，`sql_authorization_surface.freeze_gate_in_sql: false` 表示 SQL 侧不再留存按会话状态判定的冻结入口（投影视图与 `app.demo_clock()` 已由迁移 0004 撤下，`projection`／`session_clock` 两项应为空串）；授权聚合因此只能经 HTTP 读。页面身份对授权输入的写探针（`isolation.demo_app` 的 `rewrite_evaluation_option`／`rewrite_eval_dataset_version`／`rewrite_eval_freeze_window`）同样为 `DENIED`——迁移 0001 的 `ALTER DEFAULT PRIVILEGES` 会给 `app` schema 里此后新建的表自动授 DML，覆盖 0002 只想给 SELECT 的意图，所以 0004 用显式 `REVOKE` 把冻结窗口、入口目录、登记锚点与八维基线收成页面侧只读。`eval-freeze --at` 按给定时刻返回 `frozen_now`／`open_now`（2026-12-08T12:00Z 落在 2026-W49 冻结窗内，`--at` 换成 12-05 或 12-10T19:20 分别给出窗口前／后）；`eval-rolling` 用同一个注入时钟解析已闭合批次并把 `window_key` 钉在运行行上，冻结窗内进化侧读不到该批，`eval-smoke` 12 题、`eval-full` 1662 项（554×3 种子）、`eval-security` 120 项，均返回 `status: succeeded` 与一份汇总。基线口径见 [docs/architecture.md](docs/architecture.md)：`eval-full` 记 `pass_rate_stddev_pp: 0.9`、`within_two_pp: true`、`stddev_definition` 说明标准差取法，`eval-security` 记 `security_redline: "pass"`。不带 `--wait` 的等价写法是 `eval-smoke --no-wait`，随后由 `eval-worker` 容器（`docker compose -p $P logs -f eval-worker`）推进状态。

`api` 与 `eval-worker` 共用 `ONTOLOGY_DEMO_CLOCK`：前者把它注入滚动批次解析与进化侧冻结门控的真实读路径，后者用它复现同一判定。这是 Demo 里唯一的受信时钟来源——它只由操作者注入容器环境（或在 `eval-freeze`／`eval-rolling` 里以 `--at` 显式传入），HTTP 与 SSE 请求不接受调用方自带时刻，PostgreSQL 会话参数也不再参与判定，因此读者侧抬不动这道门。要验证浏览器路径，按上面的写法给 `api` 服务注入该变量后 `docker compose -p $P up -d api && docker compose -p $P restart web`，用进化凭证读冻结批次的详情／历史／SSE 应全部 `404`、evaluator 仍为 `200`；松开注入（回到墙钟，晚于 2026-W49 冻结终点 2026-12-10T00:00Z）后进化侧按授权恢复可读。旧数据卷（补修前建的）需要重放一次性任务才能拿到新列、v2 题库与撤回后的授权，`docker compose -p $P run -T --rm migrate && docker compose -p $P run -T --rm eval-bootstrap` 即可，二者幂等——`migrate` 会以 bootstrap 身份重放 0004 的 `REVOKE`/`DROP`，所以旧卷上的历史授权同样被收回，不只是新空卷干净；`eval-bootstrap` 必须跑在 bootstrap／evaluator 连接串下（Compose 的 `migrate` 与 `eval-worker` 服务），不能用页面身份。重放前先 `stop eval-worker`，避免常驻读取堵住快照重建。

`ontology-rsi verify-eval` 在 `ONTOLOGY_STORE=memory` 下跑同一条判分链，不接数据库：期望 `passed: true`、`rebuilt_truths: 674`、`rebuild_errors: []`、`annotations_missing: []`、`truth_preview_stored: false`、八个维度齐备。

## 本体读取入口（迭代 3）

本体是独立的一条只读面：`ontology` schema + `demo_ontology` 只读身份 + RLS，只有 `api`（工作台同源）与 `mcp`（FastMCP 网关）两个容器持有这条连接串，`demo_app` 对 ontology schema 连 USAGE 都没有，页面无法绕过网关直读。三个读取入口与三个 MCP 工具走**同一个读取接口**（`ontology/reader.py`），租户、业务域授权、本体版本与双时态切片全部由服务端从 Bearer 凭据解析——请求体和查询串不承载可改变身份或租户的字段（`ResolveRequest` 以 `extra="forbid"` 拒收多余键）。

角色与凭据仍由 `eval-credentials` 现场签发，迭代 3 新增两个本体角色：`domain_analyst`（跨域分析师：经营＋员工 360，带成本读取标签）与 `tenant_b_operator`（北辰集团操作员：另一租户的经营 360）。`evaluator`／`security_reviewer`／`evolution` 没有本体读取授权（`403`）。

```bash
docker compose -p ontology-d03-backend exec -T api .venv/bin/ontology-rsi eval-credentials   # 六角色 token
```

同源 HTTP（经 Nginx，`DEMO_PORT=18372` 时基址为 `http://127.0.0.1:18372`）：

```bash
curl -s "http://127.0.0.1:18372/api/ontology/manifest" -H "Authorization: Bearer $TOK"
curl -s "http://127.0.0.1:18372/api/ontology/browse?q=%E7%AD%BE%E7%BA%A6%E9%87%91%E9%A2%9D&limit=3" -H "Authorization: Bearer $TOK"
curl -s -X POST http://127.0.0.1:18372/api/ontology/resolve -H "Authorization: Bearer $TOK" \
  -H 'content-type: application/json' -d '{"concept_ids":["term:metric:contract_completion_rate"],"depth":2,"include_evidence":true}'
```

三接口都返回 `{"version":"O_demo","slice":{"as_of":...,"known_at":...}}` 加各自字段；`as_of`（业务生效）与 `known_at`（系统记录）是仅有的时态入参，缺省取受信 Demo 时钟。状态码：无/坏凭据 `401`、角色无授权 `403`、未知或不可读目标 `404`（租户 B 读不到 A 的概念与租户 A 一样是 `404`）、过滤参数无效 `422`。响应头 `X-Demo-Ontology-Tokens`／`-Ceiling`／`-Estimator` 随体给出 token 计量。

MCP 网关是同一接口的第二个**传输面**（独立容器，发布端口 `DEMO_MCP_PORT`，默认 `18382`），FastMCP Streamable HTTP、无状态 JSON 响应，工具为 `get_ontology_manifest`／`browse_semantics`／`resolve_semantics`；Bearer 凭据缺失时请求在 ASGI 闸门处直接 `401`，触不到任何工具：

```bash
curl -s -X POST http://127.0.0.1:18382/mcp -H "Authorization: Bearer $TOK" \
  -H 'content-type: application/json' -H 'accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"browse_semantics","arguments":{"q":"签约金额","limit":5}}}'
```

双时态样例切片（对 `term:metric:contract_completion_rate` 做 `depth=1` resolve，`ontology-rsi ontology-slices` 一条命令复现，`passed` 以退出码为准）：

| 切片 | as_of／known_at | 预期可见口径规则 | Mapping | 权威/自适应冲突 |
| --- | --- | --- | --- | --- |
| A 纯权威 | 均 `2026-01-15T00:00:00+00:00` | 含旧口径「有效合同过滤（旧口径）」，无新口径 | v1 组 | 0 |
| B 当前（含受治理自适应） | 均 `2026-12-01T00:00:00+00:00` | 新口径「有效合同过滤」替换旧口径，自适应别名安全并集 | v2 组 | 2（权威覆盖，Telemetry 记 `conflicts`） |
| C 知识滞后 | as_of `2026-12-01`／known_at `2026-05-01` | B 的新口径「有效合同过滤」此时尚未入库（`C_hidden_rules`），口径与 Mapping 集合是 B 的真子集 | 3 条 | 0 |

差异要点：B 相对 A「+有效合同过滤／−旧口径、Mapping v1→v2、冲突计数 0→2」；C 相对 B 只**少知道**新口径（系统时间窗把 v2 资产挡在 `created_at` 之后），不会知道得不同。三个切片同参重放逐字节一致（`all_slices_repeatable`）。

验证与度量入口（都在 `api` 容器内以真实身份执行；守卫用例需要迁移身份，读侧断言用 `demo_ontology`）：

```bash
P=ontology-d03-backend
docker compose -p $P exec -T -e DATABASE_URL=postgresql://postgres:demo_bootstrap@db:5432/ontology_demo api \
  .venv/bin/ontology-rsi ontology-verify    # schema 事实/守卫/角色隔离/RLS/连接池/token/双适配器一致性，7 节全 passed
docker compose -p $P exec -T api .venv/bin/ontology-rsi ontology-slices    # 上表切片与预期差异
docker compose -p $P exec -T api .venv/bin/ontology-rsi ontology-bench --samples 60 --concurrency 6 \
  --http-base http://api:8000 --mcp-base http://mcp:8100                   # 版本与切片固定：冷暖缓存、并发 6、HTTP 与 MCP P99
docker compose -p $P exec -T api .venv/bin/ontology-rsi ontology-bootstrap # 幂等重放本体种子（migrate 已自动执行一次）
```

`ontology-verify` 记录的事实包括：扩展版本（pgvector `0.8.7`、btree_gist `1.7`、pg_trgm `1.6`，PostgreSQL 17.11）、六条 42501 权限探针、RLS 未设身份读到 0 行、连接池三次借用（租户 A→B→A）复用同一后端进程且归还后无残留身份、`demo-tokens-v1` 估计器下的预算读数。Token 口径：`demo-tokens-v1` 是确定性离线估计器（逐 CJK 字符、逐 ASCII 词、逐标点各计 1，对序列化 JSON 计数），运行路径不依赖词表下载；对照 tiktoken `cl100k_base` 在固定样例体上实测（`operator`、切片 B，经 HTTP 面取响应：manifest 749／524、browse（`q=合同&limit=10`）1148／836、resolve（`term:metric:contract_completion_rate`、`depth=2`、含证据）2872／2259），估计器始终高于真实计数，作为文档化上界使用。性能验收 `<150 ms` 在版本 `O_demo`、切片 B、并发 6、每读 60 样本、冷暖分记的口径下记录，MCP 侧另含 20 次真实工具往返。

## 治理与进化工作面（迭代 4）

治理面把"发现问题 → 提案 → 校验 → 评估 → 签批 → 发布/回滚"整条候选状态机做成可验收的封闭链。八个 Demo 角色仍由 `eval-credentials` 现场签发（迭代 4 新增 `governance_approver` 与 `authoritative_owner`）：

```bash
docker compose -p ontology-d04-backend exec -T api .venv/bin/ontology-rsi eval-credentials
```

`migrate` 一次性任务在既有链尾装载 `docker/seed/governance-v1.json`（`gov-v1`）并把 12 个代表性工单驱动到预设状态，日志段的 `governance` 以 `"passed": true` 收口。预期状态分布：`iss:evt_coldstart_marketing`／`iss:evt_user_correction_backorder`／`iss:evt_schema_drift_contract`／`iss:evt_authoritative_org_reorg`／`iss:manual_merge_new_amount` 停 `PENDING_APPROVAL`，`iss:evt_trace_cluster_funnel`（L1）`PUBLISHED`，`iss:manual_split_headcount` `REJECTED`，`iss:manual_hotfix_channel_alias`（L1 热修）`ROLLED_BACK`，四条守卫工单 `iss:guard_missing_mapping`／`iss:guard_authority_override`／`iss:guard_dependency_cycle`／`iss:guard_temporal_window` 因确定性校验或 PG 兜底被拦成 `INCOMPLETE`，其中含预算内 `retry` 边重跑 Patch 的证明。11 项 Patch DSL（`ADD_CONCEPT`…`ATTACH_EVIDENCE`）在工单提案中全覆盖，候选数据一律落在版本前缀 `O_demo_c<slug>_a<n>` 内，与在线读路径（绑定 current release 的 `O_demo`）完全隔离。

HTTP 契约与工作台同源（`DEMO_PORT=18572` 时基址 `http://127.0.0.1:18572`），身份只从 Bearer 推导：

```bash
TOK=$(docker compose -p ontology-d04-backend exec -T api .venv/bin/ontology-rsi eval-credentials \
  | python3 -c "import json,sys;print([r['token'] for r in json.load(sys.stdin) if r['role']=='governance_approver'][0])")
curl -s localhost:18572/api/governance/issues -H "Authorization: Bearer $TOK"                     # 读授权范围内的队列
curl -s localhost:18572/api/governance/issues/iss:evt_coldstart_marketing -H "Authorization: Bearer $TOK"  # 详情：Patch/证据/影响面/四层评估/审批
curl -s -X POST localhost:18572/api/governance/issues/iss:evt_coldstart_marketing/decision \
  -H "Authorization: Bearer $TOK" -H 'content-type: application/json' -H 'Idempotency-Key: demo-1' \
  -d '{"decision":"approve","reason":"口径与证据齐备","expected_revision":<详情里的 revision>}'
```

状态码语义：无效凭证 `401`；已知工单但角色无决策权（如 `governance_approver` 签 L3）`403`；跨租户/域外/不存在同一口径 `404`；`expected_revision` 过期、幂等键复用改体、非待决状态新键决策为 `409`；缺 `Idempotency-Key` 或请求体越界字段 `422`。同键同体决策可安全重放（`200`，`candidate.approval.replayed=true`）。上面这条 approve 会把工单推进出 `PENDING_APPROVAL`，且**能安全穿越 `migrate` 重跑**：发生过真实决策或人工回滚的工单不会被种子预设覆盖，决策/转换审计与候选版本行原样保留（`bootstrap` 回执的 `issues_protected_user_action` 列出它们）；未发生外部决策的工单才按幂等预设复位，按本节顺序重放验收无需清卷。

CLI 治理入口在 `migrate` 容器（超级用户身份，候选物化与账本重置需要迁移权限）：

```bash
P=ontology-d04-backend
docker compose -p $P run -T --no-deps --rm migrate .venv/bin/ontology-rsi governance-verify     # 状态机/DSL 覆盖/守卫标记/retry 证明/幂等矩阵/决策矩阵/探测契约/影响面对拍/隔离探针/回滚零残留/评估报告/真实签批保护，passed: true
docker compose -p $P run -T --no-deps --rm migrate .venv/bin/ontology-rsi governance-bootstrap  # 幂等重放 12 单（外部决策工单受保护；无决策痕迹且终态错配整单清零重跑）
docker compose -p $P run -T --no-deps --rm migrate .venv/bin/ontology-rsi governance-triage     # 历史未挂单信号补建工单并按同 kind 模板推进状态机
docker compose -p $P run -T --no-deps --rm -i migrate .venv/bin/ontology-rsi governance-issue - < docker/seed/spec-smoke.example.json  # 现场造单并驱动全状态机（JSON 形状同种子 issues）
docker compose -p $P run -T --no-deps --rm migrate .venv/bin/ontology-rsi governance-probe "map:dws_contract_amount_v2" \
  --filter '{"contract_status": {"in": ["VOID"]}}' --limit 3   # 只读语义探测：仅登记映射、列白名单、≤20 行、3s 截止；未登记映射直接拒绝
docker compose -p $P run -T --no-deps --rm migrate .venv/bin/ontology-rsi governance-rollback iss:evt_trace_cluster_funnel --actor demo-ops  # PUBLISHED → ROLLED_BACK，候选整版退役且零残留
```

`governance-issue` 的示例 JSON 可从 `docker/seed/governance-v1.json` 的 `issues[]` 任取一条改 `id` 后喂给 stdin；工单按档位自动分流——L1 过闸即发布，L2 由 `governance_approver` 签批，L3 仅 `authoritative_owner` 且需匹配工单 `owner_binding`。四层评估（L1 结构 / L2 事实 / L3 召回 / L4 端到端）在固定 harness／模型／快照／种子下对 base 与 candidate 成对运行——L4 是真实执行完整 Agent 任务链（`browse_terms → resolve_semantics →（取数任务）query_contract_metric 只读取数 → 作答`，逐任务留可回溯 trace 锚点）；索取业务数值的任务必须在治理专用的版本化只读业务投影（`governance-bootstrap` 从 `demo-v1` 种子物化，快照 ID 与内容校验值随 L4 报告落库，见 architecture 治理面一节）上执行与在线 Demo 同款的取数工具，裁决核对业务数值、口径与约束结论是否真实落进作答——在线 `app` 表的普通订单写入不改变门控读数，快照缺失或版本不匹配则给出可理解的未通过诊断——正确术语伴随缺失或错误的业务结果判失败，并随 L4 报告进入门控 `accepted`（种子任务均带 `expected_outcome` 与可追溯配对证据，`task:east_signed_amount` 对齐 demo-v1 华东 2026 签约口径 2450.00 万元），L3 召回指标独立可核对；结果随详情接口的 `candidate.evaluation` 返回；`expected_improvements` 逐条可证伪核对，不回退才放行进闸。五类 Demo 信号（`workload_cold_start`／`trace_cluster`／`user_correction`／`schema_drift`／`authoritative_release`）在 `register_event` 同一入口自动分诊为 `iss:evt_triage_*` 工单——重复信号不多开单，非信号种类的普通数据更新进不了治理账本。状态机与契约细节集中在 [docs/architecture.md](docs/architecture.md) 治理面一节。

## 稳定内核与经验库（迭代 5）

迭代 5 不给运行面加新链路，而是把内核装配收成单点（`kernel/assembly.py::build_governed_run` 走 AgentScope 既有的 `Agent`／`Workspace`／`AgentState`／`_permission` 入口），并把 12 个可演进组件版本化绑定到发布包 `R_iter5/H_iter5/T_iter5`。可演进资产在 `docker/harness/v1/`：`manifest.json`（工具注册表）、`prompts/`（两个版本的推理基底 + 口径/跨域场景 prompt）、`tool_specs/`（三类工具契约）、`policies/`（九份声明式策略）、`workspace/skills/`（`operation_360`、`hr_360` 两个域 Skill）。装配期做引用校验：策略点名一个未登记的工具、业务域或租户，装载直接失败而不是运行时降级；子 Agent 只能继承后收窄，`harness.permission_narrowed` 事件带出 `widening_rejected`。

八个 Demo 角色仍由 `eval-credentials` 现场签发（凭证是本 Demo 隔离卷内的 Demo 凭据，不是真实账号）。迭代 5 在 `docker/seed/harness-v1.json` 的 `role_scopes` 上给每个角色补 `experience_scopes`——它同时决定该角色能浏览哪一级经验：

| 角色 | 迭代 5 用途 | 经验作用域 |
| --- | --- | --- |
| `operator` | `q_d05_caliber_fix`／`q_d05_caliber_block`（口径阻断与自动纠正） | `public` + `personal`（华东销售部） |
| `domain_analyst` | `q_d05_hr_headcount`／`q_d05_cross_domain`／`q_d05_temporal`（组织映射、双时态、跨域） | `public` + `personal` + `department`（经营分析中心） |
| `evaluator` | 只看公共经验 | `public` |
| `tenant_b_operator` | 跨租户反例（租户 `T_BRIDGE`） | `public`，且读不到 `T_ACME` 任何条目 |

最短正例（口径违规被内核自动改判后放行，末尾能看到 `harness.answer_verified`）与反例（自纠偏预算耗尽、整次运行以 `run_error` 收口，未验证文本从未出现在 `text_delta` 里）：

```bash
P=ontology-d05-backend
TOK=$(docker compose -p $P exec -T api .venv/bin/ontology-rsi eval-credentials \
  | python3 -c "import json,sys;print([r['token'] for r in json.load(sys.stdin) if r['role']=='operator'][0])")
curl -sN localhost:18872/api/runs -H "Authorization: Bearer $TOK" -H 'content-type: application/json' \
  -d '{"question_id":"q_d05_caliber_fix"}' | grep -o '"name": *"[a-z_.]*"' | sort -u   # 正例：harness.answer_verified
curl -sN localhost:18872/api/runs -H "Authorization: Bearer $TOK" -H 'content-type: application/json' \
  -d '{"question_id":"q_d05_caliber_block"}' | tail -3                                  # 反例：run_error，答复被拦下
```

内核五条断言做成可重跑的离线入口，`kernel-verify` 直接问内核而不是看运行是否变绿：

```bash
P=ontology-d05-backend
docker compose -p $P run -T --no-deps --rm api .venv/bin/ontology-rsi kernel-verify
docker compose -p $P run -T --no-deps --rm api .venv/bin/ontology-rsi kernel-verify --question q_d05_cross_domain --role domain_analyst
```

反向证明也能手工复现：把 `docker/harness/v1` 复制一份，将 `policies/verification.yaml` 的 `block_until_verified` 与 `policies/context.yaml` 的 `pin_hard_rules` 改成 `false`，再用 `HARNESS_ASSET_DIR=<副本> .venv/bin/ontology-rsi run-demo q_d05_caliber_block --frames` 跑一遍——固定内核拒绝装配这份配置（`run_error` 且没有任何 `text_delta` 帧），而不是关掉守卫照常放行未核验文本。

回执 `ok: true` 时八项检查分别为：`run-bound-to-declared-versions`（12 个组件版本 + 发布包 + harness 版本齐备）、`grant-is-bundle-intersection`（授权工具全部由发布包注册表登记、业务域全部在声明内）、`hard-rules-bound-to-scope`、`narrowing-never-widens`、`kernel-refuses-ungoverned-calls`、`compression-retains-caliber`（用一条故意丢掉口径 id 的摘要驱动真实压缩钩子，回钉后两条 `rule:*` 都在）、`unverified-answer-cannot-be-released`（驱动真实 `AnswerGate.on_reply` 两轮：断言暂存发生、外流文本 0 字、未放行 `ReplyEndEvent`、阻断计数 ≥1、第二轮终局为 `AnswerBlocked`，报的是开关的实际效果而非配置字面值）、`policy-cannot-add-capability`（复制一份资产分别把 `deny_tools` 改成未登记工具、把 `block_until_verified`/`pin_hard_rules` 改成 `false`，三处都必须拒绝装载——守住内核不变量的开关不是可收窄的配置）。

经验面是纯离线的四段投影，与运行面共用同一条脱敏链（`redact-v4`）与同一个回放接口：

```bash
P=ontology-d05-backend
docker compose -p $P run -T --no-deps --rm experience-funnel .venv/bin/ontology-rsi experience-bootstrap  # 发布 curated 条目
docker compose -p $P run -T --no-deps --rm experience-funnel .venv/bin/ontology-rsi experience-build --limit 200
docker compose -p $P run -T --no-deps --rm experience-funnel .venv/bin/ontology-rsi experience-verify --limit 200
```

`experience-build` 的回执给出四段计数（`stages`）、每条晋升判定与理由（`promotions`）、被 held out 的输入与原因（`held`）、超预算条目（`over_budget`）与泄漏点（`leaks`，应为 `[]`）。`experience-verify` 跑十三项：漏斗重复派生一致、写入条数与只读身份回读一致、episode 不超 600 token、pattern 题目数达门槛、`promo-d05-failed-run` 不出现在晋升结果、四个候选都有明确判定、发布集合零泄漏、受限作用域保留、无服务端来源章的历史轨迹不被发布（按种子复核已发布条目的证据句柄）、个人条目仅归属人可读、部门条目守部门边界、公共经验的回放句柄被裁剪、页面身份写不动发布面（`ONTOLOGY_STORE=postgres` 时由 42501 拒绝）。种子四个候选里三个必须被拒——指标不达标、只在单域验证的跨域策略、候选运行失败，理由随回执落进审计。

浏览契约与工作台同源，客户端只发 `stage`／`limit` 两个过滤参数，租户、身份、部门与受限范围一律由服务端从 token 推导：

```bash
curl -s "localhost:18872/api/experience?stage=episode&limit=5" -H "Authorization: Bearer $TOK"
curl -s localhost:18872/api/experience/exp-verified-caliber-repair -H "Authorization: Bearer $TOK"
```

`GET /api/experience` 返回 `{entries, stage, limit, available_stages}`，条目字段为 `id/stage/title/summary/domains/scope/updated_at`；`GET /api/experience/{id}` 另附 `evidence[{id,label,trace_id}]`／`metrics`／`promotion`，未授权时 `trace_id` 为 `null`（不是整条记录消失，也不是前端裁剪）。状态语义：缺凭证或验签失败 `401`；角色无经验作用域或该身份在本租户下一条读不到 `403`；条目不存在与条目在作用域外同一个 `404`（不泄露别的部门记过什么）；`stage` 非法或 `limit` 越界/非整数 `422`。晋升与核验没有 HTTP 入口——迁移 0009 把发布面建在独立 `experience` schema，页面身份 `demo_app` 只有 SELECT。

句柄泄露不等于放行：`GET /api/traces/{trace_id}` 的受限分支按**同一份**服务端验签身份与轨迹自带的来源列判定（迁移 0010 为 `app.trajectory` 追加 `tenant`／`owner_subject`／`owner_role`／`owner_department`／`visibility`／`effective_domains`，历史行按 `public` 回填以保持 D01–D04 的公开轨迹与旧入口——回填只是"当时没盖过章"的默认值，不是一次可信的归属认定）。来源根本无从判断的行按"停止复用"处理而不是按默认章放开：迁移 0010 之前写入、六列全空且题面自己声明公开的迭代 5 轨迹（如 `q_d05_cross_domain` 的历史成功/被拒运行），对任何有效身份都是 `404`、对匿名与伪造凭证是 `401`，行与事件保留在库里，漏斗也不会把它派成本租户经验。反过来，不在经验种子治理集内的 D01–D04 题目仍属旧版本公开契约，匿名 `200` 照旧；题面已声明受限的旧行则继续按种子域归属收紧。边界只看服务端可信的事实，不看调用方是否知道 id、也不看前端有没有隐藏句柄：一条章为 `public` 但运行确实持有过受限域（如 `hr_org`）的轨迹会被收紧到该受限域的归属部门，来源是别的租户的轨迹即使在种子里登记了本租户题目也不再走匿名公开入口。

```bash
P=ontology-d05-backend
TID=$(docker compose -p $P exec -T db psql -U postgres -d ontology_demo -Atc \
  "select trace_id from app.trajectory where visibility='department' order by created_at desc limit 1")
curl -s -o /dev/null -w '%{http_code}\n' localhost:18872/api/traces/$TID                                   # 401：匿名拿不到受限轨迹
curl -s -o /dev/null -w '%{http_code}\n' -H "Authorization: Bearer $(docker compose -p $P exec -T api .venv/bin/ontology-rsi eval-credentials | .venv/bin/python -c 'import json,sys;print(next(i["token"] for i in json.load(sys.stdin) if i["role"]=="operator"))')" \
  localhost:18872/api/traces/$TID                                                                          # 404：身份有效但不在该部门
```

`domain_analyst` 对同一条 `department` 轨迹得 `200` 与原 `events` 结构；`visibility='public'` 的轨迹不带凭证仍是 `200`，未知 id 对任何身份都是 `404`。前端从经验详情打开受限轨迹时在该同源请求沿用当前 Bearer，凭据只留在当次页面运行内存，切换或清除身份时取消在途请求并清掉该身份的受限内容。

## Harness 优化与版本中心（迭代 6）

迭代 6 把"证据 → 判定 → 放量"收成两本分离的账：`evolution` schema 存**证据账本**（GEPA 候选池与谱系、ACE 增量、配对复验报告、参考轨迹对齐、门控运行），`versioncenter` schema 存**运行时权重**（发布状态机 + 决策/审计）。数据全部来自版本化种子 `docker/seed/evolution-v1.json`（`evo-v3`），随 `migrate` 的一次 `bootstrap` 装载——`evo-v2` 为盲测与安全配对报告补齐 `eval_batch_id` 与 `aggregate.item_count`，聚合值因此可回溯到一次真实批次而不是孤立数字；`evo-v3` 再为每条门控运行登记报告内容指纹（`measured.report_digests`），发布绑定从此拒绝"同 ID 换了内容"的旧放行。迁移 `0011_iteration6_evolution_release.sql` 新增 HTTP 身份 `demo_release`——它对 `evolution` 只有 SELECT、对 `versioncenter` 只能走"修订号乐观锁 + Idempotency-Key"的合法写路径；迁移 `0012_iteration6_release_grants.sql` 进一步收紧：发布行只允许 SELECT+UPDATE（增删行不是 API 身份的动作），决策与审计只允许追加（无 UPDATE/DELETE），未来新建的 `versioncenter` 表也默认不授予写权限——API 与只读身份在数据库层就无法自改证据、账本或审计。迁移 `0013_iteration6_db_identities.sql` 把运行/API 身份 `demo_app` 对 `evolution`、`versioncenter` 同样收口为只读——证据写面只剩 `demo_evolution`，发布变更只剩服务端乐观锁路径。迁移 `0014_iteration6_frozen_projection.sql` 建立 `frozen` 冻结业务投影：合同与编制事实按发布锚点声明的每个 `data_snapshot` 各冻结一份，`evolution-replay` 的两侧业务读取钉在候选声明的只读快照上——事后改活表改写不了已声明快照的证据，快照未冻结即拒出证据。迁移 `0015_iteration6_frozen_manifest.sql` 给冻结面补上登记簿 `frozen.snapshot_manifest`（每个 快照×投影表 一行内容指纹与行数，这两列就是该快照的**登记身份**），引导自此是 **freeze-once**：已登记的快照 ID 不会被常规引导按活表新值重写，活表继续演化只在回执里进 `drift`；绕过引导直改冻结行按指纹进 `conflicts` 且**不自愈**，指纹差留在登记簿里供审计。已登记快照的投影**行丢失**时，恢复只有一条路：活表内容与登记的指纹＋行数**精确相符**才原样重灌（`restored`，登记身份一字不改）；对不上就进 `unrecovered` 并在 `unrecovered_detail` 点名 `快照/投影表`，保留原登记、一行不写，该快照的实况配对复验继续被拦着——漂移后的活表内容不能复用同一个快照 ID（`evolution-bootstrap` 重跑即恢复出 2500 万的那条路径已被封死）。要发布新的预期读数，走发布包锚点**显式登记**新的 `data_snapshot` 由下一次引导首冻；要找回旧内容，从可信备份还原原数据再引导重灌。同 ID 的证据因此不随重启、重导入漂移，`evolution-verify` 另有同名只读检查 `frozen-projection-integrity`。

三个新角色沿用既有 Demo Bearer 体系：L1/L2 签批走 `governance_approver`、L3 必须 `authoritative_owner`、放量只认新发的 `release_manager`；`security_reviewer` 有否决权（含灰度中回退）但没有放行权。租户归属由服务端按角色映射指派，调用方自报的租户字段一律不参与判定：不属于发布租户（如 `tenant_b_operator`）的请求在读账本之前就得 `403`，既不泄露资源存在，也拿不到任何投影内容。

```bash
P=ontology-d06-backend
DEMO_PORT=19772 DEMO_MCP_PORT=19872 DEMO_LANGFUSE_PORT=19972 \
  docker compose -p $P up --build -d --wait
docker compose -p $P exec -T api .venv/bin/ontology-rsi evolution-verify                 # 种子证据可复算，"ok": true（只读面，在线身份即可跑）
docker compose -p $P exec -T api .venv/bin/ontology-rsi evolution-gate --candidate C_evo6_ops_recall        # 只读门控重算，同样在 api 里跑
docker compose -p $P run --rm -T --no-deps evolution-writer .venv/bin/ontology-rsi \
  evolution-replay --candidate C_evo6_missing_blind                                       # 真实重跑：发布级配对报告 + 预测核对 + τ* 对齐（写侧）
docker compose -p $P run --rm -T --no-deps evolution-writer .venv/bin/ontology-rsi \
  evolution-gate --candidate C_evo6_ops_recall --write                                    # 门控落账并推进候选状态机（写侧）
docker compose -p $P exec -T api .venv/bin/python -m unittest tests.test_evolution_release -v
docker compose -p $P exec -T api .venv/bin/ontology-rsi selfcheck                        # evolution_release 段 ok: true
```

离线写侧的凭据边界是部署事实而不是应用自觉：`runtime.Settings` 里 `evolution_database_url` **没有代码内默认值**，只有 compose 显式注入 `ONTOLOGY_EVOLUTION_DATABASE_URL` 的进程才拿得到 `demo_evolution`——即 `migrate`（bootstrap 链要发布经验条目）、`experience-funnel` 与 profile 隔离的一次性服务 `evolution-writer`。常驻 `api` 不再持有这条串，`make_ledger(writer=True)` 与 `make_store(writer=True)` 在缺凭据时直接给出点名变量的错误，而不是回退到页面身份或悄悄落文件；因此在 api 里 `evolution-replay`、`evolution-gate --write` 会以可读的引导信息失败，只读的 `evolution-gate`/`evolution-verify`/审批与灰度仍照常工作。`eval-verify` 的身份探针同步改成目录回退：DSN 在进程里就直连执行语句，不在就经 `has_table_privilege` 读同一套授权事实，判定值仍保持 `READABLE`/`DENIED …` 前缀。

HTTP 面与工作台同源同凭证（契约细节在 [docs/architecture.md](docs/architecture.md) 演化证据面与版本中心一节）：`GET /api/evolution/candidates[/{id}]` 只读投影候选的 `pareto/prediction/actual/gates/report_ids/release_bundle_id`——未运行的格位返回 `null` 并带状态说明，盲测报告只有聚合值，题干、标签与答案在响应结构里没有落点；`GET /api/releases[/{id}]` 返回服务端按角色算出的 `allowed_actions` 与 `evidence` 投影——门控证据与发布行不同源时投影为 `blocked` 并列出原因，`allowed_actions` 同步抑制 `approve`，两处判断共用同一个纯函数模块而不是各算各的；`POST /api/releases/{id}/decision` 与 `.../rollout` 必须携带 `Idempotency-Key`：不带 `422`、伪造凭据 `401`、角色或租户不匹配 `403`、不可见发布 `404`、陈旧 `expected_revision`、同键换体或**证据失效** `409`、同键被另一签名身份重放 `403`。批准与放量上调在提交前按同一候选重验当前活跃基线下的门控判定、配对报告与发布包锚点，证据缺失/过期/被拒即拒绝写入；下调与回退不受此门阻拦，逃生通道始终可用。

```bash
TOK=$(docker compose -p $P exec -T api .venv/bin/ontology-rsi eval-credentials |
  python3 -c 'import json,sys;print(next(i["token"] for i in json.load(sys.stdin) if i["role"]=="release_manager"))')
curl -s -H "Authorization: Bearer $TOK" localhost:19772/api/releases | head -c 400
curl -s -o /dev/null -w '%{http_code}\n' localhost:19772/api/releases                                            # 401
curl -s -H "Authorization: Bearer $TOK" -X POST -H 'Content-Type: application/json' -H 'Idempotency-Key: demo-1' \
  -d '{"weight_percent":10,"expected_revision":999,"reason":"演示陈旧修订号"}' localhost:19772/api/releases/R_iter6/rollout   # 409
```

灰度 Demo 场景：种子把 `R_iter5` 钉在 `stable@90`、`R_iter6` 在 `canary@10`（灰度题集含 `q_d05_hr_headcount`）。对同一题连续 `POST /api/runs`，命中发布包 `R_iter6` 的流其帧内锚点即绑定候选资产树与 `H_iter6`（`assets_version: harness-assets-v2`），装配同时重绑到 `R_iter6` 自己的发布包（`authoritative_owner` 可跑完全程；operator 跑同题仍是迭代 5 的核验拦截演示，回读命中轨迹也仍走既有归属边界）；权重在流开始后无论放量到 100 还是回退到 0，都只影响**之后**的新 run，已在途的会话保持起点归属——放量动作本身用同一个 `Idempotency-Key` 重发只生效一次，`stable+canary` 权重和恒为 100 由迁移 0011 的延迟约束触发器在 COMMIT 时刻兜底。`evolution-gate --candidate C_evo6_missing_blind` 演示"缺配对报告 → 11 条判定全部 `blocked` 而非缺席"，`C_evo6_leaky` 演示题目标识/真值捷径的泄漏拦截。`evolution-replay` 的重跑以 `authoritative_owner` 身份真实执行发布级题集（覆盖 `contract_ops` 与 `hr_org` 两个域），把基线与候选两侧的实测写回 `set_key=release` 的配对报告——报告自带快照/题库/模型/harness 锚点、seed 与 `eval_batch_id`，并按域生成"非回退 ≥ −1.0pp"的预测核对；门控重算采信 `live-replay` 实测，预测被实测推翻即判 `reject`，业务口径拦截（`AnswerBlocked`）按预期行为计通过、不与兼容性失败混计。晋升生效后路由补一层**生效全量**：`R_iter6` 放量到 `stable@100` 再回滚退役后，登记在其题集里的题目不再静默服务退役基线 `H_iter5`，而是整组换绑当前稳定发布；未登记题目仍走既有 D01 在线锚点，非灰度场景的信封逐字节不变。

## 双层归因与配对反事实评测（迭代 7）

迭代 7 回答"这次到底是本体修好的还是 Harness 修好的，能不能一起发"。新增 `counterfactual` schema（迁移 `0016_iteration7_counterfactual.sql`：`run` 运行行 + `cell_report` 四格报告行，`UNIQUE(case_id, idempotency_key)` 支撑受理幂等）与版本化素材 `docker/seed/counterfactual-v1.json`（`cf-v1`）+ 候选资产树 `docker/harness/cf-h1/`（`harness-assets-cf1`）。三个预置案例全是合成数据：`CF-onto-caliber`（本体口径单点）、`CF-retrieval-drift`（检索漂移单点）、`CF-joint-coupling`（双层耦合，交互项为负 → 联合发布被阻断）。H0 取**判定时刻仍在服务的活跃稳定发布**（当前 Demo 里是 `R_iter5`/`H_iter5` + `docker/harness/v1`；晋升后由 `joint.stable_baseline` 从发布账本现取，连资产树一起绑，账本没登记可装载的树即点名 `blocked`），H1 是候选 `R_cf1`/`H_cf1`——两棵树的内容差（检索下限 0.50→0.40、纠偏 1→2 轮、证据字段收窄掉 `contract_count`）就是 Δ_H 的全部来源，内核代码一行不改。

四格是**真跑**，不是示意数字：每格 = 一个（本体轴, Harness 轴）组合，格内每题 × 每种 seed（`[101, 202, 303]`）都在 `RunHarness` 上跑一遍；O 轴由 store 的只读视图覆盖登记口径，H 轴换的是不同版本的策略文档，seed 维度落在案例声明的预置故障脚本上。统计按 §4.3 走：先按题聚合三种子再对题目求平均得到 S(O,H)，`decompose` 给出 Δ_O／Δ_H／Δ_OH／Δ_total 与恒等式残差（残差非零即拒绝出报告），区间用固定种子派生随机源的配对 percentile Bootstrap（2,000 次，`unit: percentage_points` 与 `method` 随数值一起登记），二值 Pass/Fail 另出精确 McNemar。`validate_matrix` 在判定前拦下缺格、题项截断、重复配对键、格内封套不一致、跨格锚点漂移与"H1 其实没换版本"。归因侧 §4.2 七层（R1→R7）只读事件载荷与独立重算的判分失败项，盲测期望层只在离线侧参与聚合计数（逐条 `declared`/`agrees` 不进投影，接口只出聚合准确率），Demo 案例实测 1.0 ≥ 0.85 门槛；`ontology.browse` 记的是裁切后模型真正拿到的候选集，并登记裁切前条数（`retrieval_policy.returned_before_trim`），所以两格检索下限之差在留痕与判定上都看得见；§4.4 六个 Oracle 探针只在隔离的离线重放视图里生效，补丁越界的取值在装载前就被 `policy_feasibility` 与种子审计点名拒绝，`confirmed` 要"探针层 == 最早观测层 ∧ ≥2 个种子恢复 ∧ 无竞争接缝"三条同时成立，一次恢复只算 `probable`。

```bash
P=ontology-d07-backend
DEMO_PORT=21272 DEMO_MCP_PORT=21372 DEMO_LANGFUSE_PORT=21472 \
  docker compose -p $P --profile counterfactual up --build -d --wait
docker compose -p $P run --rm -T --no-deps counterfactual-bootstrap   # 装载 cf-v1 案例并做无库自检
docker compose -p $P run --rm -T --no-deps counterfactual-runner      # 队列领取 → 真跑四格 → 落账（drain --limit 6）
docker compose -p $P run --rm -T --no-deps counterfactual-verify      # 读取侧再核绑定：报告/基线/快照内容/锚点
docker compose -p $P exec -T api .venv/bin/ontology-rsi selfcheck     # counterfactual 段与 evolution_release 段同时 ok
docker compose -p $P exec -T api .venv/bin/python -m unittest tests.test_counterfactual -v
```

单个案例也可以直接受控执行（写侧凭据只在一次性服务里，`api` 容器造不出那条连接）：

```bash
docker compose -p $P run --rm -T --no-deps counterfactual-runner .venv/bin/ontology-rsi \
  counterfactual-run --case CF-onto-caliber --idempotency-key demo-d07-1
docker compose -p $P exec -T api .venv/bin/ontology-rsi evolution-gate --candidate C_evo6_ops_recall \
  --joint-run <上一步输出的 run_id>      # 联合证据经正常入口进发布判定；门控判定前按库内现值再复核一次绑定，报告已被同案例重跑迁走的旧运行读作 `blocked` 而不是重放旧绿灯
```

界面沿用现有 Demo Bearer，页面只提交已登记的 `case_id`：`GET /api/counterfactual/cases` 给 `{id,title,domains,can_run}`（`can_run` 由服务端按角色算好），`GET /api/counterfactual/runs` 给 `{id,case_id,status}`，`POST /api/counterfactual/runs` 只受理不执行、必须带 `Idempotency-Key`，`GET /api/counterfactual/runs/{run_id}` 追加 `diagnosis/interventions/matrix/effects/confidence_intervals/gate`（跑完才有值）。标准答案、Oracle 指令、阈值与门控结果在请求模型里没有字段可落（`extra="forbid"` → `422`），执行与写结果只发生在离线一次性入口；题项级判分明细在落账前就被抹掉，盲测标签只以聚合值出现。缺凭证／伪造 `401`、跨租户与无发布权限触发 `403`、未知运行与未登记案例 `404`、同幂等键换案例 `409`、**同一把键被另一个签名身份复用 `403`**（不回显对方的受理单号与案例，归属不被改写）、请求体越界或缺 `Idempotency-Key` `422`；证据引用的 `trace_id` 按调用方自己的轨迹归属逐条裁剪——与 `GET /api/traces/{trace_id}` 同一口径，读不到的置 `null` 但记录保留，查无此行同样不给句柄；未跑完或被判据拒绝的运行返回空矩阵 + `failures` + 中文说明，页面不从示意数据推断放行。

```bash
TOK=$(docker compose -p $P exec -T api .venv/bin/ontology-rsi eval-credentials |
  python3 -c 'import json,sys;print(next(i["token"] for i in json.load(sys.stdin) if i["role"]=="release_manager"))')
curl -s -H "Authorization: Bearer $TOK" localhost:21272/api/counterfactual/cases | head -c 400
curl -s -o /dev/null -w '%{http_code}\n' localhost:21272/api/counterfactual/cases                              # 401
curl -s -H "Authorization: Bearer $TOK" -X POST -H 'Content-Type: application/json' \
  -d '{"case_id":"CF-onto-caliber","gate":"pass"}' -H 'Idempotency-Key: demo-d07-x' \
  localhost:21272/api/counterfactual/runs                                                                        # 422
```

`counterfactual-verify` 是这套判据的红/绿自检：种子完整性、四格真跑数值、五类残缺矩阵必须被拒、联合证据的换绑／改写／越权基线／快照漂移必须被检出、启动锚点在锁定后必须保持、投影不得泄漏盲测值、HTTP 面只有四个入口。持久化调度与重试预算已由下一节的迭代 8 承接（`scheduler-worker` 常驻领取 + 每步幂等键），本迭代只提供受控的一次性与队列领取入口。

## 持久化调度与四域演示（迭代 8）

[架构图](docs/architecture.svg) 中的 Temporal Server 每 5 秒启动一次 `EvolutionSupervisor` 工作流。常驻 Worker 从 `ontology-evolution` 队列领取 Activity，调用七角色状态机。Temporal 专用卷保存调度计划与执行历史，PostgreSQL 记录业务快照、任务、签批、扣费和发布。首次构建需要下载固定版本的 CLI 和 Python 依赖，缓存就绪后可在本地运行。这里使用带持久卷的单节点开发服务器，仅供合成数据 Demo。

**首次演练请使用新项目名和空卷**。以下命令从双签前的 0% 开始。默认迭代 6 的种子已在 10% 灰度，重跑迁移会保留已有发布权重。指定常驻服务可避免把一次性核验任务当成常驻服务等待，同时会自动启动其依赖。

```bash
export P=ontology-d08-backend DEMO_RELEASE_STAGE=before_canary
export DEMO_PORT=22172 DEMO_MCP_PORT=22272 DEMO_LANGFUSE_PORT=22372
docker compose -p "$P" --profile scheduler up --build -d --wait web mcp eval-worker scheduler-worker
docker compose -p "$P" exec -T temporal temporal schedule describe --schedule-id evolution-supervisor
docker compose -p "$P" exec -T temporal temporal workflow list --limit 5
docker compose -p "$P" exec -T scheduler-worker .venv/bin/python -m unittest discover -s tests -v
docker compose -p "$P" exec -T scheduler-worker .venv/bin/ontology-rsi scheduler-verify
docker compose -p "$P" exec -T api .venv/bin/ontology-rsi selfcheck
docker compose -p "$P" exec -T api .venv/bin/ontology-rsi eval-credentials
```

在工作台「调度与四域演示」用 `release_manager` 触发跨域 Demo，记录任务 ID。分别用 `authoritative_owner` 与 `governance_approver` 打开任务并签批经营、员工两域。单签时版本表应为 `R_iter5 100%`、`R_iter6 0%`。双签后等待 Worker 写入 10%，记录灰度开始时刻。常规与高优校验任务不能替该跨域包放量。到达观察窗口后，用发布经理回滚并核对版本表与回执耗时。

`scheduler-verify` 会在独立 Demo 账本上登记固定探针并扣一次模拟费用，重跑复用探针。请使用有离线写权限的 Worker 运行。API 仅运行只读自检，Temporal 服务没有进化写凭据。

混合触发、模拟时钟与熔断都在服务端：常规批次为"新增有效轨迹 ≥ 30 **或** 距上次 Checkpoint ≥ 7 天"，高优为 Schema DDL 变更、核心指标口径发布、单域准确率骤降**严格 > 5 pp**（种子里员工360 的 −6.4 pp 触发、经营360 的 −1.2 pp 不触发），熔断为最多 8 轮 + 月度 200M Token 达 80% 置 `warning_active`、达 100% 置 `paused_regular`——熔断只停常规批次，紧急安全与 Schema 兼容性校验照旧跑。时钟只认 `ONTOLOGY_DEMO_CLOCK` 或离线 `scheduler-tick --at`：

```bash
# 将时间替换为灰度开始时刻加 24 小时。保持 ONTOLOGY_DEMO_CLOCK 未设置。
# 只写模拟时钟，待下一个 Temporal 工作流执行晋升。
docker compose -p "$P" exec -T scheduler-worker .venv/bin/ontology-rsi scheduler-tick --clock-only --at 2026-12-13T12:00:00+00:00
docker compose -p "$P" logs --tail 10 scheduler-worker
# 调试时可单独运行一轮
docker compose -p "$P" exec -T scheduler-worker .venv/bin/ontology-rsi scheduler-tick --batch 8
```

`--at` 的结果写进 `scheduler.setting.clock`，为的是让 api 与 worker 两个容器**判同一时刻**——否则 24 小时灰度观察会在两个进程里得出两个结论。请求体、查询串与请求头都没有字段能自带时刻（越界即 `422`）。

题库从迭代 2 的 554 题扩到 **1024 题覆盖经营/营销/员工/物四个 360**（288/256/240/240，生成器 `sched-bank-v1`、种子 `20261208`），走的是独立命名空间 `q8-*`：`ds-iter2-v2` 的固定/开发/盲测/安全/滚动集一字未改，`eval-verify` 仍 `"passed": true`。零重复与零泄漏是构造出来的——每题带合成样本编号子句，且新库与迭代 2 固定/盲测题干集合实际对撞要求交集为空；三个种子（20261208/20261209/20261210）重跑同输出。L4 只在四个白名单算子上编排（`OntologyPreFetch`/`ParallelMetricQuery`/`DynamicTeamSpawn`/`CrossDomainCaliberVerify`），`dag.validate` 的四道闸门（白名单、节点数上限、无环、预算与权限）任一不过即 `gate: rejected`，收益不采信模板宣称值而由关键路径 `makespan_ms` 重算。AGE 是否按需启用给的是**实测**报告（`overview.age_evaluation`）：四域图规模与 ≥4 跳负载、同 PG 实例会话临时表上 `WITH RECURSIVE` 的 p50/p95、`pg_available_extensions` 探针，据此出 `keep_recursive_cte`/`defer_age`/`enable_age` 与逐条理由（当前 Demo 落库的结论是 `defer_age`：≥4 跳负载占 37.9%、最长 6 跳达成，但实测 p95 远在 1500ms 预算内、桥接覆盖 0.994 高于下限）——无库环境走同图同形状的进程内递归并如实标注 `measured.method`，不预拉图数据库镜像。

端到端演示跑的是 `SCH-DEMO-roi-region-productivity`（"今年经营业绩 + 各区域人力投入的投入产出"）：口径陷阱落在 `time_grain`（累计值 × 年末静态快照）与 `org_scope`（区域↔人力组织缺映射边 → Team 漏拉起 HR Analyst），对齐后 A/B/C/D 四格给出正协同的反事实证据，`operations` 与 `workforce` 两个域各由所辖 Owner 签批，再走 10% 灰度 → 模拟 24 小时观察 → 100% 晋升 → 授权一键回滚。回滚的 `rollback_duration_ms` 是同一次调用里实测的控制面耗时（Demo 实测数十毫秒级，`sla_seconds: 300` 与 `within_sla` 随附），在线路由立即回到旧稳定发布包而在飞会话仍绑流开始时的快照；同一把键重放复用首次落库的那份实测数字，不会伪造第二次"回滚很快"。

界面沿用现有 Demo Bearer，八个入口全是"投影 + 受控受理"：`GET /api/scheduler/overview` 与 CLI `scheduler-verify` 调同一个投影函数，`GET /jobs` 只读队列，`POST /triggers` 只受理不执行（自带的 `accuracy_drop_pp` 只作事件载荷，与服务端实测值比对留痕），`GET /jobs/{job_id}` 出七节点轨迹与签批门，`POST /jobs/{job_id}/approve` 只认所辖域 Owner 且同域二次签批 `409`，`GET /api/scheduler/versions` 与 Version Center 读同一份发布账本（`can_rollback` 由服务端按"该行正在承接流量 ∧ 有可回退落点 ∧ 角色被允许"算出，页面只按 flags 渲染按钮），`POST /api/scheduler/versions/{release_id}/rollback` 与向后兼容的 `POST /api/scheduler/rollback` 走同一个 `_rollback_response`，耗时字段服务端实测、调用方不可自带。匿名/无效凭证 `401`，越权、跨租户、跨身份复用幂等键 `403`，未知或不可见资源 `404`，陈旧修订号、同主体同键换体、预算熔断挡住常规批次 `409`，非法输入、缺 `Idempotency-Key`（长度 ≥ 4）或请求体越界字段 `422`；租户判定先于任何账本读取，存在性本身不泄漏。

### D08 共享 HTTP 字段契约（`prompts/d08-shared.md` 同源）

写路径要 `Idempotency-Key`，请求体一律 `extra="forbid"`；键名与类型以下为准，旧诊断键只作附加键保留。

| 入口 | 契约键（类型） |
| --- | --- |
| `GET /overview` | 顶层 `clock_now: string`（与 `clock.value` 同源同刻）；`budget.{monthly_token_limit,tokens_used,usage_ratio,warning_threshold,warning_active,paused_regular,max_rounds}`（`tokens_used`/`usage_ratio` 是 `tokens_spent`/`ratio` 的同源别名）；`triggers` 平铺 `trajectory_threshold`/`trajectories_since_checkpoint`/`days_threshold`/`days_since_checkpoint`/`accuracy_drop_threshold_pp`；`eval_assets.total_questions` + `eval_assets.domains` 以 `operations`/`marketing`/`workforce`/`asset` 为键，每域 `{label,questions,…}`；`age_evaluation.{evaluated:bool,threshold_hops,max_observed_hops:number\|null,recommendation:string\|null,rationale:string\|null}`；顶层 `permissions.{can_trigger,can_rollback,approvable_domains:string[]}` |
| `GET /jobs/{job_id}` | `steps[*].{role,status,attempt:number,idempotency_key,input_summary:string\|null,output_summary:string\|null,updated_at:string\|null}`；`approvals[*].{domain,required_role,status,actor:string\|null,reason:string\|null,decided_at:string\|null}`——未签时按**需签域**先给 `status:"pending"` 占位行，`actor` 永远是字符串或 `null`（不是对象）；`canary` 在灰度真未开跑时为 **`null`**，开跑后为 `{release_id,weight_percent,started_at,observe_hours_required,observe_hours_elapsed,ready_to_promote,…}` 且观察时长按服务端 `clock_now` 现算，计划态走附加键 `canary_plan`；`l4_dag` 非空时含 `operators`/`nodes`/`validated:boolean`；`cross_domain_alignment` 非空时含 `domains`/`time_grain:string`/`org_scope_aligned:boolean`/非空 `regions`；`notes` 每项是纯字符串（不再出现 `"['…', '…']"` 的 list-repr） |
| `POST /jobs/{job_id}/approve` | 请求体 `{domain,decision:"approve"\|"reject",reason,expected_revision}`（非法值 `422`，内部归一为落账用的 `approved`/`rejected`）；响应 `{job,replayed,…}`，`job` 与 `GET /jobs/{job_id}` 完全同形 |
| `GET /versions` | 顶层 `{active_release_id:string\|null,history:[{release_id,ontology_version,harness_version,model_version,status,weight_percent,revision,domains,can_rollback,updated_at:string\|null}]}`，`versions` 是 `history` 的同源别名 |
| `POST /versions/{release_id}/rollback` | 请求体 `{target_release_id?,reason,expected_revision}`；响应含 `release`（恢复服役的发布行，`status:"stable"`、`weight_percent:100`）、`previous_release_id:string\|null`、`rollback_duration_ms:number`（服务端实测，同键重放复用首次读数）、`audit_id:string`（非空，同键重放复用第一条）、`replayed:boolean` |

两处行为补修钉住"演示可复现"：签批后 Worker 放量若被发布账本拒绝，`_advance_canary` 最多再试 `contracts.CANARY_LANDING_BLOCK_LIMIT` 个 tick 就把作业落到 `failed` 并留一条可行动 note（不再每 tick 复读 note、也不让 `canary` 假装已开跑）；月度预算熔断跟着服务端时钟跨月结转（`trigger.roll_budget_cycle`，`scheduler-tick --at` 跨进下一个自然月即清零 `tokens_spent` 并恢复常规批次，同月或时钟回拨不清零）。跨域 ROI 演示的候选来自版本化种子绑定 `release_binding.candidate_release_id`，一次晋升+回滚就把该枚发布包消费掉（`rolled_back` 在发布状态机里只能退役、不能再放量）——重放种子不会把它拉回来，因为 `evolution-bootstrap` 有意只刷新定义列、`status/revision/weight_percent` 三列以库为准（发布账本是运行态，不是配置）。因此常驻库上的 ROI 链路是"每套种子阶梯一次"：要再跑一遍完整灰度→晋升→回滚，按 README 的并行任务口径换一个独立 Compose 项目名与端口起干净卷（`DEMO_PORT=… docker compose -p <新项目> --profile scheduler up --build -d`），第二次触发会如实停在 `failed` 并给出同一句 note，而不是伪造一次"灰度已生效"。


```bash
TOK=$(docker compose -p $P exec -T api .venv/bin/ontology-rsi eval-credentials |
  python3 -c 'import json,sys;print(next(i["token"] for i in json.load(sys.stdin) if i["role"]=="authoritative_owner"))')
curl -s -H "Authorization: Bearer $TOK" localhost:22172/api/scheduler/overview |
  python3 -c 'import json,sys;d=json.load(sys.stdin);print(d["budget"], d["triggers"]["regular_batch"])'
curl -s -o /dev/null -w '%{http_code}\n' localhost:22172/api/scheduler/overview                        # 401
curl -s -H "Authorization: Bearer $TOK" -X POST -H 'Content-Type: application/json' \
  -d '{"kind":"high_priority_event","event_type":"accuracy_drop","domain":"workforce","accuracy_drop_pp":6.4,"at":"2030-01-01T00:00:00+00:00"}' \
  -H 'Idempotency-Key: demo-d08-x' localhost:22172/api/scheduler/triggers                               # 422（请求体带不进时刻）
```

## 验证基线

```bash
DEMO_PORT=18080 docker compose -p ontology-d01 exec -T api .venv/bin/python -m unittest discover -s tests -v
DEMO_PORT=18080 docker compose -p ontology-d01 exec -T api .venv/bin/ontology-rsi selfcheck
DEMO_PORT=18080 docker compose -p ontology-d01 exec -T web wget -qO- http://127.0.0.1/api/health
DEMO_PORT=18080 docker compose -p ontology-d01 exec -T web wget -qO- http://127.0.0.1/api/demo/trace |
  DEMO_PORT=18080 docker compose -p ontology-d01 exec -T api .venv/bin/ontology-rsi validate-trace -
```

健康检查应返回 `{"status":"ready"}`。基线轨迹摘要应包含 `R_demo`、`D_demo` 和 `event_count: 3`；缺失版本锚点、未知事件名称或无效 JSON 以退出码 `2` 结束。`selfcheck` 用内存适配器跑完正常取数、事件全覆盖、缺失锚点和脚本化故障四类场景，输出 `"passed": true`、八类事件覆盖、隔离队列原因与统计，任何断言失败以退出码 `2` 结束。

按 `trace_id` 取回轨迹、检查分区与观测链路：

```bash
DEMO_PORT=18080 docker compose -p ontology-d01 exec -T api .venv/bin/ontology-rsi show-trace <trace_id>
DEMO_PORT=18080 docker compose -p ontology-d01 exec -T api .venv/bin/ontology-rsi verify-spans <trace_id>
DEMO_PORT=18080 docker compose -p ontology-d01 exec -T api .venv/bin/ontology-rsi verify-langfuse <trace_id>
DEMO_PORT=18080 docker compose -p ontology-d01 exec -T api .venv/bin/ontology-rsi replay-observations
DEMO_PORT=18080 docker compose -p ontology-d01 exec -T api .venv/bin/ontology-rsi build-experience --limit 20
```

`verify-spans` 轮询 Tempo，期望 `trace_id_matches`、`root_span`、`anchors_complete`、`events_complete` 均为 `true`——后者表示八个语义事件确实落到了 Span 上。`verify-langfuse` 用同一条 `trace_id` 轮询 Langfuse 公开 API，期望 `trace_found`、`trace_id_matches` 为 `true` 且 `observation_count` 大于零（观测类型为 `SPAN`／`TOOL`／`GENERATION`／`AGENT`）。`replay-observations` 把导出失败落盘的 OTLP/JSON 批次重新推送，期望 `remaining: 0`。`build-experience` 追加脱敏语料到 `experience` 卷的 `corpus.jsonl`，期望 `leaks: []`——文本规则与金额字段名两条路径都不命中，事件载荷里的 `repaired_amount_wan` 一类读数替换为 `[已脱敏:金额]` 占位符。停止 `otel-collector` 后运行一次，`GET /api/demo/spool` 应看到 `pending` 行与失败原因；恢复 Collector 再执行补偿即可清零，被补偿的运行随后同样能通过 `verify-spans` 与 `verify-langfuse`。

并行任务使用不同项目名和端口，随后 `exec`、`ps`、`logs`、`down` 沿用同一 `-p`。以下命令使用独立数据卷，不触碰默认环境。

```bash
ONTOLOGY_OBSERVABILITY=on DEMO_PORT=18071 docker compose -p ontology-d01-backend --profile observability up --build -d --wait
ONTOLOGY_OBSERVABILITY=on DEMO_PORT=18081 docker compose -p ontology-t01 --profile observability up --build -d --wait
ONTOLOGY_OBSERVABILITY=on DEMO_PORT=18172 DEMO_LANGFUSE_PORT=18272 \
  docker compose -p ontology-d02-backend --profile observability up --build -d --wait
DEMO_PORT=18372 DEMO_LANGFUSE_PORT=18472 DEMO_MCP_PORT=18382 \
  docker compose -p ontology-d03-backend up --build -d --wait
DEMO_PORT=18872 DEMO_MCP_PORT=18972 DEMO_LANGFUSE_PORT=19072 \
  docker compose -p ontology-d05-backend --profile observability up --build -d --wait
DEMO_PORT=22172 DEMO_MCP_PORT=22272 DEMO_LANGFUSE_PORT=22372 \
  DEMO_RELEASE_STAGE=before_canary docker compose -p ontology-d08-backend --profile scheduler up --build -d --wait web mcp eval-worker scheduler-worker
```

## 仓库入口

| 文件 | 用途 |
| --- | --- |
| [AGENTS.md](AGENTS.md) | 开发 Agent 与测试 Agent 的入口 |
| [docs/agent-delivery.md](docs/agent-delivery.md) | 8 对开发与测试任务、派发模板、候选提交和复验方式 |
| [docs/roadmap.md](docs/roadmap.md) | 需求映射、AgentScope 正式版策略、Demo 资产、容器与迭代验收 |
| [docs/architecture.md](docs/architecture.md) | 执行面、进化面、前端和数据库接口，含运行接口的事件次序与失败行为 |
| [compose.yaml](compose.yaml) | 工作台、API、数据库、迁移任务与观测 profile |
| [docker/migrations](docker/migrations) | 版本化 SQL 迁移与分区轨迹表（迭代 3 起含 `0005_iteration3_ontology.sql`，迭代 5 起含 `0009_iteration5_experience.sql` 与 `0010_iteration5_trace_provenance.sql`，迭代 6 起含 `0011_iteration6_evolution_release.sql`、`0012_iteration6_release_grants.sql`、`0013_iteration6_db_identities.sql`、`0014_iteration6_frozen_projection.sql` 与 `0015_iteration6_frozen_manifest.sql`） |
| [docker/seed/demo-v1.json](docker/seed/demo-v1.json) | `demo-v1` 题库、发布包与只读业务快照 |
| [docker/seed/ontology-v1.json](docker/seed/ontology-v1.json) | `onto-v1` 本体资产：双时态概念、映射、规则、证据、守卫样本与确定性扩展 |
| [docker/seed/harness-v1.json](docker/seed/harness-v1.json) | `harness-v1` 内核锚点：角色作用域（含 `experience_scopes`）、迭代 5 题目与脚本、强制口径与业务事实 |
| [docker/harness/v1](docker/harness/v1) | `H_iter5` 可演进资产：组件清单、Prompt、工具契约、九份声明式策略与两个域 Skill |
| [docker/seed/experience-v1.json](docker/seed/experience-v1.json) | `exp-v1` 经验漏斗种子：晋升门槛、题目→作用域/业务域映射、curated 条目与四个晋升候选 |
| [docker/seed/evolution-v1.json](docker/seed/evolution-v1.json) | `evo-v3` 演化证据种子：GEPA 池/谱系、ACE 增量、配对复验报告、τ* 参考轨迹、六个门控运行（含报告内容指纹）与三个发布定义 |
| [docker/harness/v2](docker/harness/v2) | `H_iter6` 候选资产树（`harness-assets-v2`）：v1 之上的最小 ACE 增量，供灰度运行与膨胀率实测 |
| [docker/seed/counterfactual-v1.json](docker/seed/counterfactual-v1.json) | `cf-v1` 反事实素材：三个预置故障案例（本体口径／检索漂移／双层耦合）、§4.2 七层阈值、§4.3 统计口径（三种子、Bootstrap 2000、−2.0pp 冲突下限）与 `H0`/`H1` 轴视图声明；判分口径与 Oracle 指令只在这份种子与离线链里被服务端读取 |
| [docker/harness/cf-h1](docker/harness/cf-h1) | `H_cf1` 反事实候选资产树（`harness-assets-cf1`）：v2 派生，只动检索／核验／提示词三个组件版本，Δ_H 与 Δ_OH 全部由这份文档内容差产生 |
| [docker/migrations/0016_iteration7_counterfactual.sql](docker/migrations/0016_iteration7_counterfactual.sql) | `counterfactual` schema：`run` 运行行与 `cell_report` 四格报告行，在线身份默认仅 SELECT、另对 `run` 单点加授 INSERT 作受控受理入口（无 UPDATE/DELETE），报告行与状态推进的 DML 只授离线身份，报告行以 `report_id` 为主键重写并把归属迁到最新运行 |
| [docker/seed/scheduler-v1.json](docker/seed/scheduler-v1.json) | `sched-v1` 调度面唯一事实源：预算与熔断阈值、Checkpoint 与有效轨迹计数、混合触发事件台账、四域日准确率、1024 题题库元数据、七角色 I/O 契约、四个 L4 白名单算子与 DAG 模板、AGE 评估输入、跨域 ROI 演示脚本与发布绑定（全为合成 Demo 资产） |
| [docker/migrations/0017_iteration8_scheduler.sql](docker/migrations/0017_iteration8_scheduler.sql) | `scheduler` schema：`job`/`step`/`charge`/`approval`/`audit`/`setting` 六表（幂等键唯一约束 + `revision` 乐观锁 + 租约列），离线身份全量 DML、在线身份仅 SELECT 加受理/签批所需的 INSERT 与列级 UPDATE，轮次/扣费/发布绑定/租约对页面身份不可写 |
| [src/agent_ontology_rsi/scheduler/](src/agent_ontology_rsi/scheduler/) | 迭代 8 调度面：`contracts`（状态机/阈值/HTTP 语义）、`ledger`（内存与 PostgreSQL 双适配器）、`supervisor`（七角色与发布阶梯）、`trigger`（混合触发与时钟熔断）、`eval_assets`（四域 1024 题）、`dag`（受控 L4 编排）、`age`（AGE 评估实测）、`release`（与 Version Center 同源的发布桥与实测回滚）、`overview`/`http`（概览投影与八入口）、`verify`/`seed`（端到端复核与种子自检） |
| [tests/test_scheduler.py](tests/test_scheduler.py) | 迭代 8 状态机单测：状态机与阈值、触发判定与 5 pp 边界、熔断前后扣费与跨月结转、七角色幂等重放、放量受阻的有界熔断、题库零重复/零泄漏/三 seed 复算、L4 四道闸门与关键路径、AGE 决策口径、版本单源与回滚语义、共享 HTTP 契约键形 |
| [compose.yaml](compose.yaml) 的 `scheduler` profile | `temporal`、`scheduler-bootstrap`、`scheduler-worker` 和一次性 `scheduler-verify`，调度专网不发布主机端口 |
| [Temporal 工作流](src/agent_ontology_rsi/temporal_workflow.py) · [Worker](src/agent_ontology_rsi/scheduler/temporal_worker.py) · [单测](tests/test_temporal_worker.py) | 调度注册、工作流沙箱、重叠策略、重试和暂停状态 |

Python 契约与运行入口在 `src/agent_ontology_rsi/`，React 工作台位于 `web/`，数据库与观测配置位于 `docker/`。
