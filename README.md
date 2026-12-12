# Agent Ontology RSI

用一套可重放的企业合成数据，演示业务本体与 Agent Harness 如何共同改进。先问“华东区域 2026 年已签约合同额是多少万元？”，查看 Agent 采用了哪些概念、证据和规则。再把经营业绩与人力投入放在一起分析，观察系统如何发现统计周期和组织范围的偏差，评测修复方案，并在两位业务负责人批准后灰度发布。

[快速开始](#快速开始) · [跨域发布演练](#持久化调度与四域演示迭代-8) · [模块与接口](docs/modules.md) · [复验指南](docs/verification.md) · [架构与契约](docs/architecture.md) · [路线图](docs/roadmap.md)

## 快速开始

在仓库根目录使用支持 `--wait` 的 Docker Compose 和 Bash 或 Zsh。完整环境支持 Linux 容器的 amd64 和 arm64 架构。首次构建需要联网下载镜像和依赖。Python、Node.js 和数据库均在容器内运行。默认使用 AgentScope 2.0.13 和确定性脚本模型，无需模型密钥。所有业务数据、身份和审批均为本地 Demo 专用。

以下命令启动带调度的工作台。**首次演练使用新项目名和空卷**，以便从双签前的 0% 开始。后续命令在同一终端执行。

```bash
export P=ontology-readme DEMO_PORT=8080 DEMO_MCP_PORT=18382
export DEMO_RELEASE_STAGE=before_canary
unset ONTOLOGY_DEMO_CLOCK
docker compose -p "$P" --profile scheduler up --build -d --wait web mcp eval-worker scheduler-worker
curl -fsS "http://127.0.0.1:$DEMO_PORT/api/health"
```

健康检查返回 `{"status":"ready"}` 后，打开 [工作台](http://127.0.0.1:8080)。在「轨迹工作台」选择华东签约合同额问题，点击「提交运行」。页面会逐步显示回复、语义事件和版本信息。也可以从命令行发起一次独立请求，查看原始 SSE 事件流。

```bash
curl -fsSN "http://127.0.0.1:$DEMO_PORT/api/runs" \
  -H 'Content-Type: application/json' \
  -d '{"question_id":"q_east_2026_signed"}'
```

第一帧 `started` 包含版本信息，`text_delta` 与 `semantic_event` 交错返回。成功时从 `done` 取出 `trace_id`，可在工作台回查。若收到 `run_error`，本次运行已终止。

只需问答、评测和本体查询时，可以在新终端用 `docker compose up --build -d --wait web mcp eval-worker` 启动基础环境。它使用默认项目名和端口，**不启动 Temporal**。若已运行上面的完整环境，无需再启动基础环境。

## 系统如何工作

![Agent Ontology RSI 架构，展示线上只读会话、持久化调度与审批发布](docs/architecture.svg)

- **在线问答**由 React 工作台经 Nginx 访问 FastAPI。新会话绑定一个发布包 `ReleaseBundle(O, H, M)`，固定本体、Harness 和模型版本。业务查询只读，轨迹与审计另行持久化。发布切换不改变已开始的会话。
- **离线评测**基于冻结快照重放轨迹。四格反事实评测分别运行基线、仅改本体、仅改 Harness、两者同时修改，区分单项收益与交互影响。
- **调度与发布**由 Temporal 触发七角色流程，PostgreSQL 保存快照、轮次、扣费、签批与发布记录。版本中心决定新请求的路由。浏览器只提交操作，权限与门控由服务端判定。

## 持久化调度与四域演示（迭代 8）

四域题库包含经营、营销、员工、物共 1024 道合成题。下面选用经营与员工两域，演示如何把区域业绩与同期人力投入对齐。**演练会改变当前 Demo 卷中的时钟和发布状态**。

### 1. 准备模拟时钟和身份

在触发任务前固定业务时间，便于精确复现 24 小时观察窗口。Temporal 仍按真实时间每 5 秒调度一次。

```bash
docker compose -p "$P" exec -T scheduler-worker .venv/bin/ontology-rsi scheduler-tick --clock-only --at 2026-12-12T12:00:00Z
docker compose -p "$P" exec -T api .venv/bin/ontology-rsi eval-credentials
```

在「调度与四域演示」中，把相应角色的 `token` 值粘贴到「Demo 凭据」，点击「连接身份」。只复制值，无需添加 `Bearer`。换人时先清除身份，再用同一任务 ID 打开详情。请勿把令牌写入仓库或截图。

### 2. 触发任务并完成双签

| 顺序 | Demo 角色 | 操作与预期结果 |
| --- | --- | --- |
| 1 | `release_manager` | 点击「触发经营＋员工跨域投入产出 Demo」，记下任务 ID。等到任务进入 `awaiting_approval`，检查七角色步骤、同期及组织范围对齐结果。 |
| 2 | `authoritative_owner` | 填写签批理由，通过经营域审批。此时 `R_iter5` 仍为 100%，`R_iter6` 为 0%。 |
| 3 | `governance_approver` | 通过员工域审批。等待 Worker 执行，确认版本表显示 `R_iter5` 为 90%、`R_iter6` 为 10%。 |

### 3. 晋升并回滚

确认 10% 已生效后再执行下方命令。它只推进业务时钟，晋升由下一次工作流完成。

```bash
docker compose -p "$P" exec -T scheduler-worker .venv/bin/ontology-rsi scheduler-tick --clock-only --at 2026-12-13T12:00:00Z
```

在版本历史中确认 `R_iter6` 到达 `stable`、权重 100%。切回 `release_manager`，填写回滚理由，在该版本行点击「回滚」并确认。检查回执耗时、审计 ID 和权重。此时 `R_iter5` 应恢复至 100%，`R_iter6` 为 `rolled_back`、0%。[复验指南](docs/verification.md) 给出了检查新请求路由、重启恢复和阈值的步骤。

## 运行与排查

| 现象 | 处理方法 |
| --- | --- |
| 端口占用 | 启动前修改 `DEMO_PORT` 和 `DEMO_MCP_PORT`，浏览器使用新的工作台端口。并行运行还要更换 `P`。 |
| 启动失败或任务不推进 | 查看下方服务状态和日志。迁移与种子任务正常结束时显示 `Exited (0)`。检查 `temporal` 和 `scheduler-worker` 是否健康。 |
| 重建 API 后出现 502 | 确认 API 健康后执行 `docker compose -p "$P" restart web`，让 Nginx 重新解析服务地址。 |
| 接口返回 401、403 或 409 | 分别检查凭据、角色权限、最新修订号或当前状态。冲突后刷新任务并核实操作是否已生效。 |
| 初始就有 10% 流量，或回滚后想再演练 | 默认种子从 10% 开始。重跑迁移保留原卷的发布记录。停止当前项目，换一个新的 `P` 并按快速开始重新启动。 |

```bash
docker compose -p "$P" --profile scheduler ps -a
docker compose -p "$P" --profile scheduler logs --tail 50 migrate scheduler-bootstrap temporal scheduler-worker api
```

停止完整环境并保留数据库、经验和 Temporal 历史卷。使用相同项目名和快速开始命令可恢复服务。

```bash
docker compose -p "$P" --profile scheduler down
```

如需永久删除这一套 Demo 数据，先确认项目名，再在同一条 `down` 命令末尾加 `-v`。单节点 Temporal 开发服务器和内置凭据仅供本机演示，请勿用于生产或暴露到公网。

## 深入阅读

| 目标 | 入口 |
| --- | --- |
| 查阅各模块的角色、HTTP、MCP 与 CLI 示例 | [模块与接口手册](docs/modules.md) |
| 执行单测、历史回归、故障恢复或接入观测 | [复验与观测指南](docs/verification.md) |
| 理解数据隔离、状态机和发布约束 | [系统架构图](docs/architecture.svg) · [架构与契约](docs/architecture.md) |
| 核对迭代范围与交付方式 | [路线图](docs/roadmap.md) · [交接与任务单](docs/agent-delivery.md) · [协作入口](AGENTS.md) |
| 阅读代码与数据 | [后端](src/agent_ontology_rsi/) · [前端](web/src/) · [数据库迁移](docker/migrations/) · [Demo 种子](docker/seed/) · [测试](tests/) |
