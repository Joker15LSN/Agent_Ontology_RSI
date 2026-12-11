-- 迭代 6 补修 · 实况发布级报告与 HTTP 身份的最小权限收口。
--
-- T06 独立验收指出 0011 把 versioncenter 的整 schema DML 发给了 demo_release：
-- 「只走合法写路径」当时只写在注释里，库层并没有兜底。本迁移把它变成事实：
-- 1) ``evolution.report.set_key`` 放开 ``release``——evolution-replay 现在会落
--    实况配对报告（rep_live_{candidate}_{side}_release），仍只有离线属主链路能写；
-- 2) 发布行：HTTP 侧保留 SELECT（读面/证据）与 UPDATE（决策与放量的 CAS），
--    收掉 INSERT/DELETE——发布行只能由 GitOps 引导新增，不能凭空造行、更不能抹账。
-- 3) ``release_decision`` / ``release_audit`` 收掉 UPDATE/DELETE：签批与审计是
--    append-only 事实，HTTP 身份只能追加，改不了也删不了已落账的裁决；
-- 4) 默认权限同步收敛：postgres 属主后续在 versioncenter 新建的表对 demo_release
--    只给 SELECT，不再继承 0011 的整段 DML。

BEGIN;

-- 1) 实况发布级报告的库层入口。
ALTER TABLE evolution.report DROP CONSTRAINT IF EXISTS report_set_key_check;
ALTER TABLE evolution.report ADD CONSTRAINT report_set_key_check
    CHECK (set_key IN ('dev', 'core', 'blind', 'security', 'release'));

-- 2) 发布行：允许 CAS 更新与只读，禁止经 HTTP 造行或抹行。
REVOKE INSERT, DELETE ON versioncenter.release FROM demo_release;

-- 3) 决策与审计：append-only。
REVOKE UPDATE, DELETE ON versioncenter.release_decision FROM demo_release;
REVOKE UPDATE, DELETE ON versioncenter.release_audit FROM demo_release;

-- 4) 未来表的默认授权同口径收敛。
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA versioncenter
    REVOKE INSERT, UPDATE, DELETE ON TABLES FROM demo_release;

COMMIT;
