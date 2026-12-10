# Agent Ontology RSI

企业本体与 Agent Harness 双层协同进化项目。线上执行面在会话启动时绑定 `ReleaseBundle(O, H, M)`，执行只读查询并发出结构化轨迹。离线进化面消费轨迹、诊断问题、生成候选变更，经确定性校验、评测和审批后，由版本中心管理发布、灰度与回滚。

迭代 1 在 Docker Compose 骨架上接入了真实 AgentScope 2.0.13 执行链路：项目自带的确定性脚本模型驱动 `Agent.reply_stream`，六个 Demo 工具通过 `RuntimeData` 接口读取经营本体与合同数据，八个语义事件写入按分区存储的 PostgreSQL 轨迹，SSE 把运行过程推给工作台。默认环境不依赖任何外部模型或模型密钥。

## 本地运行

```bash
docker compose up --build -d --wait
```

工作台地址为 [http://127.0.0.1:8080](http://127.0.0.1:8080)。`db` 首次启动时初始化 PostgreSQL 扩展和 Demo 角色，一次性任务 `migrate` 应用 `docker/migrations/*.sql` 并加载幂等种子 `docker/seed/demo-v1.json`，`api` 等待该任务成功后才启动。数据卷随 Compose 项目隔离，`docker compose down` 停止并移除服务容器但保留数据卷。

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
