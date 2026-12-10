# 架构与契约

## 初始化与运行形态

浏览器只访问 Nginx 容器。静态 React 页面由 Nginx 托管，`/api/` 通过同源代理访问 Python API。FastAPI 通过 Compose 网络访问 PostgreSQL 17。数据库初始化启用 `vector`、`btree_gist` 和 `pg_trgm`，API 使用单独的 Demo 登录角色连接。初始化的 `GET /api/health` 检查 PostgreSQL 连通性，`GET /api/demo/trace` 从共享契约生成固定合成轨迹。页面可加载轨迹和展开事件载荷。

迭代 1 在这条链路接上真实 AgentScope 运行时、确定性模型适配器、SSE、轨迹持久化和迁移／种子服务。迭代 3 增加 MCP 容器，后续为 Evaluation、Evolution 和 Scheduler 增加独立 Worker，并按需要启用观测 profile。部署组件优先从 [迭代计划的镜像表](roadmap.md#技术与部署约定) 取本地镜像。

## 执行面与进化面

| 边界 | 职责 |
| --- | --- |
| 线上执行面 | 会话开始选择并固定 `ReleaseBundle(O,H,M)`。按授权访问语义和工具，输出结构化轨迹。会话运行中继续使用起始包。 |
| 离线进化面 | 从授权轨迹和冻结数据构建候选，回放、统计与审批都按候选版本执行。独立身份读取盲测集，向其他服务返回授权结果。 |
| 发布控制 | 由确定性程序检查兼容性、门控结果与审批证据，再切换权重或回滚。关键动作记录操作者、候选、当前版本与审计事件。 |
| React 工作台 | 发起授权请求并呈现服务端状态、结果和错误。高代价或改变状态的操作通过 API 请求并关联任务或审计 ID。 |

## 影响其他任务的契约变更

- 出站轨迹可通过 `Trajectory` 校验。`envelope` 使用 `enterprise.*` 字段作为序列化版本锚点，`events` 采用名称与对象载荷。现有 CLI 和浏览器共用该契约。
- 涉及迁移、API、事件、Demo 格式或前端容器对接时，在交付说明列出变化和受影响的已有入口。数据写入以版本化迁移与幂等种子为入口，持久化应用状态由 PostgreSQL 命名卷承载。
- Demo 数据可在隔离 Compose 项目中重建。角色隔离测试需使用应用和 Worker 的实际容器身份，包含成功、拒绝及失败重试的路径。

需求依据为《企业本体与 Agent Harness 双层协同自进化系统：架构设计、核心算法与工程落地指南》。[迭代计划](roadmap.md) 已按章节登记功能与验收口径，原稿是本机来源。[技术规格原稿](</Users/liusongnan/.gemini/antigravity/brain/7eb7ba36-a686-4cd7-a402-7a41a3d27dea/technical_implementation_spec.md)
