-- 迭代 6 二轮补修 · 运行/API 连接身份与离线写侧隔离。
--
-- T06 二轮独立验收证明 0011 遗留的口子：api/mcp 用的 demo_app 对 ``evolution`` 与
-- ``versioncenter`` 握有整段 DML——绕过服务端状态机就能直改证据、拨动发布修订号、
-- 抹掉审计行（验收脚本以 demo_app 事务内 UPDATE 发布行得逞为证，随后回滚）。
-- 0012 只收窄了 demo_release，正常运行身份没有收口。本迁移把它变成库层事实：
-- 1) ``evolution`` 的离线写面移交 demo_evolution——它就是 compose 里
--    ``ONTOLOGY_EVOLUTION_DATABASE_URL`` 指向的身份（0009 起 experience 晋升同款），
--    evolution-replay / evolution-gate --write 自此经它写报告、门控运行与候选状态；
-- 2) demo_app 降为两本账的只读身份：SELECT 保留（前端投影与 API 读路径不受影响），
--    INSERT/UPDATE/DELETE 全部回收——发布变更只能经 demo_release 的乐观锁 CAS 写面，
--    证据变更只能经离线演化身份；
-- 3) 默认权限同步收敛：postgres 属主未来在这两个 schema 新建的表不再继承 demo_app 写权。

BEGIN;

-- 1) 离线写身份：demo_evolution 对证据账本全 DML。
GRANT USAGE ON SCHEMA evolution TO demo_evolution;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA evolution TO demo_evolution;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA evolution
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO demo_evolution;

-- 2) 运行身份收口：demo_app 对证据与发布账本只读。
REVOKE INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA evolution FROM demo_app;
REVOKE INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA versioncenter FROM demo_app;

-- 3) 未来表的默认授权同口径收敛。
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA evolution
    REVOKE INSERT, UPDATE, DELETE ON TABLES FROM demo_app;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA versioncenter
    REVOKE INSERT, UPDATE, DELETE ON TABLES FROM demo_app;

COMMIT;
