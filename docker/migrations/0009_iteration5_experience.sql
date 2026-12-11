-- 迭代 5：经验漏斗的发布面。
--
-- 为什么不落在 app 里：0001 对 app schema 设置了
-- `ALTER DEFAULT PRIVILEGES IN SCHEMA app GRANT SELECT,INSERT,UPDATE,DELETE ... TO demo_app`，
-- 因此新建在 app 里的表页面身份可以直接改写。经验条目是离线漏斗的产物，线上只允许浏览：
-- 晋升与核验只由独立身份（demo_evolution）写入，api/mcp 用的 demo_app 只有 SELECT，
-- 所以"通过请求创建/晋升经验"在数据库层就不成立，而不只是应用层没提供这个入口。
-- 与 0001~0008 一样按文件名排序执行且幂等，旧卷重放即可补齐。

-- 1) 先建不可登录的所有者：bootstrap 以超级用户建表，写侧身份只有 DML，读侧身份只有 SELECT。
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'experience_owner') THEN
        CREATE ROLE experience_owner NOLOGIN;
    END IF;
END
$$;

CREATE SCHEMA IF NOT EXISTS experience AUTHORIZATION experience_owner;

-- 2) 发布条目：一条经验一行，四阶段与三级作用域用 CHECK 冻结，越界写入直接被数据库拒绝。
--    updated_at 保留种子/轨迹里的原始时刻（而非落库时刻），重复构建才能得到同一份集合。
CREATE TABLE IF NOT EXISTS experience.entry (
    entry_id text PRIMARY KEY,
    stage text NOT NULL CHECK (stage IN ('episode', 'pattern', 'verified')),
    kind text NOT NULL,
    title text NOT NULL,
    summary text NOT NULL,
    domains text[] NOT NULL DEFAULT '{}',
    scope text NOT NULL CHECK (scope IN ('public', 'department', 'personal')),
    tenant text NOT NULL DEFAULT '',
    department text NOT NULL DEFAULT '',
    owner_subject text NOT NULL DEFAULT '',
    evidence jsonb NOT NULL DEFAULT '[]'::jsonb,
    metrics jsonb NOT NULL DEFAULT '{}'::jsonb,
    promotion jsonb,
    status text NOT NULL DEFAULT 'open',
    source text NOT NULL DEFAULT 'seed',
    updated_at text NOT NULL,
    published_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS entry_stage_idx ON experience.entry (stage, updated_at DESC);
CREATE INDEX IF NOT EXISTS entry_scope_idx ON experience.entry (scope, tenant, department);

-- 3) 授权：读侧 demo_app 只 SELECT；写侧 demo_evolution 只有这张表的 DML，
--    没有 DDL，也没有其它 schema 的新增权限。REVOKE ... FROM PUBLIC 保证
--    ontology/mcp/governance 等其它身份连 USAGE 都拿不到，页面侧无法互相借用身份。
REVOKE ALL ON SCHEMA experience FROM PUBLIC;
GRANT USAGE ON SCHEMA experience TO demo_app, demo_evolution;
GRANT SELECT ON experience.entry TO demo_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON experience.entry TO demo_evolution;
ALTER DEFAULT PRIVILEGES IN SCHEMA experience GRANT SELECT ON TABLES TO demo_app;
ALTER DEFAULT PRIVILEGES IN SCHEMA experience GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO demo_evolution;
ALTER TABLE experience.entry OWNER TO experience_owner;
ALTER SCHEMA experience OWNER TO experience_owner;
