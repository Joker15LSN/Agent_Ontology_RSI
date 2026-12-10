# Agent 协作入口

1. 领取任务时，读取 [Agent 交接与任务单](docs/agent-delivery.md) 对应的开发或测试任务，再读 [迭代计划](docs/roadmap.md) 的当期验收。交接以明确的 Git 提交为准。
2. 运行项目、构建前端或执行测试，使用 [README](README.md) 的 Docker Compose 命令。并行任务使用独立 Compose 项目名和端口，数据来自版本化 Demo 种子。
3. 修改 API、数据库、权限或发布流程前，读取 [架构与契约](docs/architecture.md)。线上运行只读绑定发布包，离线流程处理候选，服务端负责权限和发布判定。
4. 开发 Agent 交付可复现的候选提交和验证说明。测试 Agent 针对同一提交独立运行验收，按验收项报告复现证据与结论。任务格式见交接文档。
