# Agent Ontology RSI

企业本体与 Agent Harness 双层协同进化项目。线上执行面在会话启动时绑定 `ReleaseBundle(O, H, M)`，执行只读查询并发出结构化轨迹。离线进化面消费轨迹、诊断问题、生成候选变更，经确定性校验、评测和审批后，由版本中心管理发布、灰度与回滚。

迭代 1 在 Docker Compose 骨架上接入了真实 AgentScope 2.0.13 执行链路：项目自带的确定性脚本模型驱动 `Agent.reply_stream`，六个 Demo 工具通过 `RuntimeData` 接口读取经营本体与合同数据，八个语义事件写入按分区存储的 PostgreSQL 轨迹，SSE 把运行过程推给工作台。默认环境不依赖任何外部模型或模型密钥。

## 本地运行

```bash
docker compose up --build -d --wait
```

工作台地址为 [http://127.0.0.1:8080](http://127.0.0.1:8080)。`db` 首次启动时初始化 PostgreSQL 扩展和 Demo 角色，一次性任务 `migrate` 应用 `docker/migrations/*.sql` 并加载幂等种子 `docker/seed/demo-v1.json`，`api` 等待该任务成功后才启动。迭代 2 另有一次性 `eval-bootstrap`（以超级用户物化冻结快照与题库）与常驻 `eval-worker`（唯一持有 evaluator 连接串的独立评测容器，不对外提供端口）；`api` 不依赖 `eval-bootstrap`，评测资产缺失时工作台仍照常启动。数据卷随 Compose 项目隔离，`docker compose down` 停止并移除服务容器但保留数据卷。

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
```

## 仓库入口

| 文件 | 用途 |
| --- | --- |
| [AGENTS.md](AGENTS.md) | 开发 Agent 与测试 Agent 的入口 |
| [docs/agent-delivery.md](docs/agent-delivery.md) | 8 对开发与测试任务、派发模板、候选提交和复验方式 |
| [docs/roadmap.md](docs/roadmap.md) | 需求映射、AgentScope 正式版策略、Demo 资产、容器与迭代验收 |
| [docs/architecture.md](docs/architecture.md) | 执行面、进化面、前端和数据库接口，含运行接口的事件次序与失败行为 |
| [compose.yaml](compose.yaml) | 工作台、API、数据库、迁移任务与观测 profile |
| [docker/migrations](docker/migrations) | 版本化 SQL 迁移与分区轨迹表 |
| [docker/seed/demo-v1.json](docker/seed/demo-v1.json) | `demo-v1` 题库、发布包与只读业务快照 |

Python 契约与运行入口在 `src/agent_ontology_rsi/`，React 工作台位于 `web/`，数据库与观测配置位于 `docker/`。
