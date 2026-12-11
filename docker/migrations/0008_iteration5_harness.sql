-- 迭代 5：稳定内核的业务事实与强制口径镜像。
--
-- 为什么不落在 app 里：0001 对 app schema 执行了
-- `ALTER DEFAULT PRIVILEGES IN SCHEMA app GRANT SELECT,INSERT,UPDATE,DELETE ... TO demo_app`
-- （见 0005 开头的同一条说明），因此新建在 app 里的表页面身份可以直接改写。组织单元、在职
-- 人数与强制口径是内核做口径判定与越权判定的输入，只能由一次性 bootstrap 写入、由 api/mcp
-- 只读消费，所以独立成 harness schema 并只授 SELECT。
-- 与 0001~0007 一样按文件名排序执行且幂等，旧卷重放即可补齐。

-- 1) 轨迹事件名单扩展。
--    §5.1 的八个名称是冻结的评测覆盖面，harness.* 三个是固定内核自己留下的证据事件：
--    contracts.py 里它们分属两个枚举，评测的覆盖分母与既有断言不变，这里只是让同一份轨迹
--    文档能落到同一张分区表，而不是把内核证据挤进隔离队列。
ALTER TABLE app.trajectory_event DROP CONSTRAINT IF EXISTS trajectory_event_name_check;
ALTER TABLE app.trajectory_event ADD CONSTRAINT trajectory_event_name_check CHECK (
    name IN (
        'ontology.browse',
        'ontology.resolve',
        'ontology.rule_applied',
        'agent.plan_created',
        'agent.plan_revised',
        'agent.team_spawned',
        'agent.tool_retry',
        'evaluation.rule_violation',
        'harness.answer_blocked',
        'harness.answer_verified',
        'harness.permission_narrowed'
    )
);

-- 2) 组织单元：区域与部门的父子关系，resolve_org_unit 的唯一事实源。
--    先建不可登录的所有者：bootstrap 以超级用户建表并写入，读侧身份永远拿不到 DML。
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'harness_owner') THEN
        CREATE ROLE harness_owner NOLOGIN;
    END IF;
END
$$;

CREATE SCHEMA IF NOT EXISTS harness AUTHORIZATION harness_owner;

CREATE TABLE IF NOT EXISTS harness.org_unit (
    org_id text PRIMARY KEY,
    kind text NOT NULL CHECK (kind IN ('region', 'department')),
    name text NOT NULL,
    parent_org_id text REFERENCES harness.org_unit (org_id),
    region text,
    tenant text,
    positions integer
);

CREATE INDEX IF NOT EXISTS org_unit_parent_idx ON harness.org_unit (parent_org_id, name);

-- 3) 在职人数事实：按部门 × 期间 × 口径存放，口径判定在读取时发生而不是在写入时烧死。
CREATE TABLE IF NOT EXISTS harness.headcount_fact (
    fact_id text PRIMARY KEY,
    department text NOT NULL,
    region text NOT NULL,
    period text NOT NULL,
    caliber text NOT NULL CHECK (caliber IN ('active', 'pending_leave')),
    headcount integer NOT NULL CHECK (headcount >= 0)
);

CREATE INDEX IF NOT EXISTS headcount_fact_lookup_idx
    ON harness.headcount_fact (period, region, department, caliber);

-- 4) 强制业务口径镜像：内核绑定的是资产声明，这里保留一份可查询的工程事实，
--    让 tool 与口径的对应关系能被独立复核（mirror_source 指出它的权威声明在哪张表）。
CREATE TABLE IF NOT EXISTS harness.hard_rule (
    rule_id text PRIMARY KEY,
    domain text NOT NULL,
    concept_id text NOT NULL,
    tool text NOT NULL,
    mandatory_field text NOT NULL,
    mandatory_value text NOT NULL,
    statement text NOT NULL,
    mirror_source text
);

CREATE INDEX IF NOT EXISTS hard_rule_tool_idx ON harness.hard_rule (tool);

-- 5) 授权：bootstrap 以超级用户写入，读侧身份只有 SELECT；schema 与表一并转给不可登录的所有者，
--    让"谁读"与"谁拥有"分离，外键的引用完整性检查也有 schema 使用权（见 0005 的同一条理由）。
REVOKE ALL ON SCHEMA harness FROM PUBLIC;
GRANT USAGE ON SCHEMA harness TO demo_app, demo_evolution;
GRANT SELECT ON harness.org_unit, harness.headcount_fact, harness.hard_rule TO demo_app, demo_evolution;
ALTER DEFAULT PRIVILEGES IN SCHEMA harness GRANT SELECT ON TABLES TO demo_app;
ALTER TABLE harness.org_unit OWNER TO harness_owner;
ALTER TABLE harness.headcount_fact OWNER TO harness_owner;
ALTER TABLE harness.hard_rule OWNER TO harness_owner;
ALTER SCHEMA harness OWNER TO harness_owner;
