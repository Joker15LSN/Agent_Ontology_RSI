# Agent Ontology RSI

企业本体与 Agent Harness 双层协同进化项目。线上执行面在会话启动时绑定 `ReleaseBundle(O, H, M)`，执行只读查询并发出结构化轨迹。离线进化面消费轨迹、诊断问题、生成候选变更，经确定性校验、评测和审批后，由版本中心管理发布、灰度与回滚。

初始化版本以 Docker Compose 运行 React、Python API 和 PostgreSQL 17。打开工作台并点击「查看演示轨迹」，可查看从后端获取的 `R_demo` 发布包、`D_demo` 快照和三条语义事件。AgentScope 实际运行、轨迹持久化、评测、本体与发布流程交由后续迭代实现。

## 本地运行

```bash
docker compose up --build -d --wait
```

工作台地址为 [http://127.0.0.1:8080](http://127.0.0.1:8080)。默认使用本机缓存的 Python、Node、Nginx 和 pgvector 镜像，首次构建补齐锁定的 Python 和 npm 依赖。数据库第一次启动时初始化 PostgreSQL 扩展和 Demo 角色，数据卷随 Compose 项目隔离。`docker compose down` 停止并移除服务容器，保留数据卷。

## 验证基线

```bash
docker compose exec -T api .venv/bin/python -m unittest discover -s tests -v
docker compose exec -T web wget -qO- http://127.0.0.1/api/health
docker compose exec -T web wget -qO- http://127.0.0.1/api/demo/trace |
  docker compose exec -T api .venv/bin/ontology-rsi validate-trace -
```

健康检查应返回 `{"status":"ready"}`。轨迹摘要应包含 `R_demo`、`D_demo` 和 `event_count: 3`。缺失版本锚点、未知事件名称或无效 JSON 会以退出码 `2` 结束。

并行验收时使用不同项目名和端口。以下命令使用独立的数据卷，随后执行 `exec`、`ps`、`logs` 或 `down` 时沿用 `-p ontology-t01`。

```bash
DEMO_PORT=18081 docker compose -p ontology-t01 up --build -d --wait
```

## 仓库入口

| 文件 | 用途 |
| --- | --- |
| [AGENTS.md](AGENTS.md) | 开发 Agent 与测试 Agent 的入口 |
| [docs/agent-delivery.md](docs/agent-delivery.md) | 8 对开发与测试任务、派发模板、候选提交和复验方式 |
| [docs/roadmap.md](docs/roadmap.md) | 需求映射、AgentScope 正式版策略、Demo 资产、容器与迭代验收 |
| [docs/architecture.md](docs/architecture.md) | 执行面、进化面、前端和数据库接口 |
| [compose.yaml](compose.yaml) | 工作台、API 和数据库服务定义 |

Python 契约与服务入口在 `src/agent_ontology_rsi/`，React 工作台位于 `web/`，数据库启动 SQL 位于 `docker/`。
