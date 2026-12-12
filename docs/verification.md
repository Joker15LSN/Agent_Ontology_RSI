# 复验与观测指南

[快速开始](../README.md#快速开始) · [各模块示例](modules.md) · [交接记录模板](agent-delivery.md)

使用独立工作树、独立 Compose 项目和空卷。所有示例从仓库根目录执行，沿用 [README 完整环境](../README.md#快速开始) 设置的 `P`、`DEMO_PORT` 和 `DEMO_MCP_PORT`。并行验收应在启动前同时更换项目名和端口。记录提交、镜像、种子、操作顺序和查询结果，保存证据时去掉令牌与连接串。

## 确认版本和基础链路

```bash
git rev-parse HEAD
docker compose -p "$P" --profile scheduler images
docker compose -p "$P" --profile scheduler ps -a
curl -fsS "http://127.0.0.1:$DEMO_PORT/api/demo/trace" |
  docker compose -p "$P" exec -T api .venv/bin/ontology-rsi validate-trace -
docker compose -p "$P" exec -T api .venv/bin/ontology-rsi selfcheck
```

固定轨迹应包含 `R_demo`、`D_demo` 与 `event_count: 3`。缺失版本锚点、未知事件或无效 JSON 会让校验命令以退出码 2 结束。`selfcheck` 应显示 `passed: true`。其中会主动模拟失败，最终以汇总结果判定。实际会话请另行执行 [README 的 SSE 请求](../README.md#快速开始)。

## 单测与调度核验

调度镜像包含 Python Temporal SDK。使用它执行全量单测，可覆盖仅在该镜像中启用的测试。调度核验会写入模拟探针及计费记录，应在隔离项目中执行。

```bash
docker compose -p "$P" exec -T scheduler-worker .venv/bin/python -m unittest discover -s tests -v
docker compose -p "$P" exec -T temporal temporal schedule describe --schedule-id evolution-supervisor
docker compose -p "$P" exec -T temporal temporal workflow list --limit 5
for n in 1 2; do
  docker compose -p "$P" exec -T scheduler-worker .venv/bin/ontology-rsi scheduler-verify
done
```

| 核验项 | 预期 |
| --- | --- |
| 工作流 | 计划 `evolution-supervisor` 每 5 秒触发，重叠策略为 `Skip`，队列为 `ontology-evolution`。 |
| 常规与高优触发 | 有效轨迹增量达到 30 条或距上个检查点达到 7 天。单域准确率下滑严格超过 5 个百分点才按下滑事件触发。 |
| 预算 | 单任务最多 8 轮。月度 2 亿模拟 Token 用量达到 80% 时告警，达到 100% 时暂停常规批次。紧急任务可继续执行。 |
| 四域资产 | `summary.question_bank` 共 1024 题，重复题和与固定集、盲测集的重叠均为 0。查看 `summary.age` 了解递归查询耗时与 AGE 评估结论。 |
| 可重复执行 | 两次核验均应返回 `ok: true` 和空的 `summary.failed`。比较同一任务和轮次的记录，其他排队任务仍可能增加总用量。 |

种子包含预算耗尽和达到轮次上限的场景。看到 `paused_regular` 时先核对用量、任务类型与失败原因。跨域演练仍可单独触发。

## 灰度、恢复与回滚

按 [跨域发布演练](../README.md#持久化调度与四域演示迭代-8) 从空卷开始。下列检查需在对应步骤插入执行。模拟业务时间用于验证观察窗口，回滚耗时按真实时间统计。

1. **恢复调度**。完成双签并看到 10% 后，执行下方重启命令。等服务健康后确认计划仍存在，原任务 ID、冻结快照、已完成步骤与扣费记录保持一致。重启不应产生第二条 10% 放量记录。
2. **检查边界**。若灰度起点为 README 中的 12 月 12 日 12:00 UTC，先推进至下一天的 11:59:59 UTC，等至少一个调度周期，确认仍为 10%。再按 README 推进 1 秒，确认变为 100%。若采用其他起点，应相应调整两个时间。
3. **验证路由**。全量后和回滚后各执行一次下面的探针，保存两次 `started` 事件。浏览器中从确认回滚开始计时，核对回执与审计 ID，目标为 5 分钟内完成。

```bash
docker compose -p "$P" --profile scheduler restart temporal
docker compose -p "$P" --profile scheduler up -d --wait --no-deps --no-build temporal
docker compose -p "$P" --profile scheduler ps
docker compose -p "$P" exec -T temporal temporal schedule describe --schedule-id evolution-supervisor
```

```bash
docker compose -p "$P" exec -T scheduler-worker .venv/bin/ontology-rsi scheduler-tick --clock-only --at 2026-12-13T11:59:59Z
```

路由探针使用可切换发布包的 `q_d05_caliber_fix`，首次上手的华东合同额问题固定在 `R_demo`，无法反映这次切换。

```bash
TOK=$(docker compose -p "$P" exec -T api .venv/bin/ontology-rsi eval-credentials |
  docker compose -p "$P" exec -T api .venv/bin/python -c 'import json,sys; print(next(r["token"] for r in json.load(sys.stdin) if r["role"]=="operator"))')
curl -fsSN "http://127.0.0.1:$DEMO_PORT/api/runs" \
  -H "Authorization: Bearer $TOK" -H 'Content-Type: application/json' \
  -d '{"question_id":"q_d05_caliber_fix"}'
unset TOK
```

| 运行时点 | 发布包 | Harness | 本体 |
| --- | --- | --- | --- |
| 全量后 | `R_iter6` | `H_iter6` | `O_iter5` |
| 回滚后新请求 | `R_iter5` | `H_iter5` | `O_iter5` |

### 可选的 Worker 中断测试

仅在专用验收栈执行。另起一次从 0% 开始的演练，在触发任务前用独立数据库会话暂时阻塞步骤写入。保留第一个终端等待事务自动释放。

```bash
docker compose -p "$P" exec -T db psql -X -v ON_ERROR_STOP=1 -U postgres -d ontology_demo \
  -c 'BEGIN; LOCK TABLE scheduler.step IN SHARE MODE; SELECT pg_sleep(65); COMMIT;'
```

立即在浏览器触发任务，在第二个终端设置相同的 `P`，检查最新扣费与步骤。若未观察到该任务已扣费、尚未写入步骤的窗口，此次不计为中断复验。

```bash
docker compose -p "$P" exec -T db psql -X -U postgres -d ontology_demo \
  -c 'SELECT * FROM scheduler.charge;' -c 'SELECT * FROM scheduler.step;'
```

确认窗口后执行以下命令。等待上方事务结束和 Temporal 重试，再运行相同的只读查询。应看到同一任务、同一轮只扣费一次，七角色步骤齐全，任务进入待签批状态。若锁持续时间已超过重试窗口，检查后续工作流和 Worker 日志。

```bash
docker compose -p "$P" --profile scheduler kill -s SIGKILL scheduler-worker
docker compose -p "$P" --profile scheduler up -d --no-deps --no-build scheduler-worker
docker compose -p "$P" --profile scheduler logs --tail 30 scheduler-worker
```

## 历史模块回归

建议在跨域演练前或回滚恢复稳定基线后执行。核验会运行探针、生成经验和写入反事实报告，先完成数据库迁移与种子装载，再使用 `--no-deps` 避免反复引导。反事实任务依次装载、运行、核验，大批量回放需要等待。

```bash
docker compose -p "$P" exec -T eval-worker .venv/bin/ontology-rsi eval-verify
docker compose -p "$P" run --rm -T --no-deps migrate .venv/bin/ontology-rsi ontology-verify
docker compose -p "$P" run --rm -T --no-deps migrate .venv/bin/ontology-rsi governance-verify
docker compose -p "$P" exec -T api .venv/bin/ontology-rsi kernel-verify
docker compose -p "$P" run --rm -T --no-deps experience-funnel .venv/bin/ontology-rsi experience-verify --limit 200
docker compose -p "$P" exec -T api .venv/bin/ontology-rsi evolution-verify
docker compose -p "$P" --profile counterfactual run --rm -T --no-deps counterfactual-bootstrap
docker compose -p "$P" --profile counterfactual run --rm -T --no-deps counterfactual-runner
docker compose -p "$P" --profile counterfactual run --rm -T --no-deps counterfactual-verify
```

评测、本体和治理检查返回 `passed: true`。内核、经验、演化及反事实检查返回 `ok: true`。页面回归依次打开轨迹、评测、本体、治理、经验、优化候选、版本中心、归因与反事实，核对身份切换后旧数据已清除。各接口的预期状态码见[模块手册](modules.md)。

## 可选观测环境

在新终端启动独立观测项目。该组合需要额外镜像和内存。使用不同的 Web、MCP 和 Langfuse 端口可与完整环境并行。

```bash
export P=ontology-observe DEMO_PORT=18090 DEMO_MCP_PORT=18091 DEMO_LANGFUSE_PORT=18092
export ONTOLOGY_OBSERVABILITY=on
docker compose -p "$P" --profile observability up --build -d --wait web mcp eval-worker otel-collector tempo langfuse-web langfuse-worker
```

打开 [观测项目的工作台](http://127.0.0.1:18090)，重新提交一条问题。将返回的 `trace_id` 赋给 `TRACE_ID`。[Langfuse](http://127.0.0.1:18092) 默认 Demo 账号为 `demo@ontology.local`，密码为 `ontology_demo_pw`。仅限本机隔离使用。

```bash
docker compose -p "$P" exec -T api .venv/bin/ontology-rsi show-trace "${TRACE_ID:?请先指定 TRACE_ID}"
docker compose -p "$P" exec -T api .venv/bin/ontology-rsi verify-spans "$TRACE_ID"
docker compose -p "$P" exec -T api .venv/bin/ontology-rsi verify-langfuse "$TRACE_ID"
```

Tempo 应能关联相同轨迹 ID、根 Span、版本锚点及语义事件。Langfuse 使用同一轨迹 ID 查询。导出失败时运行结果仍可保存，待观测组件恢复后执行 `docker compose -p "$P" exec -T api .venv/bin/ontology-rsi replay-observations` 重试。

```bash
docker compose -p "$P" --profile observability down
```

## 验收记录

本地合成数据基线 `15fb919` 使用 AgentScope 2.0.13、确定性模型、`sched-v1` 和空卷。439 项单测、两轮各 155 项调度检查以及 25 项反事实检查均通过。独立浏览器演练中，回滚从确认至界面反馈为 482 毫秒，服务端记录 26 毫秒。该次结果只代表这一套本机 Demo 的观测值，复验时请记录本次测量和运行环境。
