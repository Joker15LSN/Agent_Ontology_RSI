-- 迭代 6 · 演化中心与版本中心：evolution 证据 schema、versioncenter 发布权重 schema、
-- 只读发布身份 demo_release 与权重守恒的存储层兜底。
--
-- 权限分工与 0006 同构，但方向相反地服务 §5.4/§5.5：
-- 1) ``evolution`` 是**证据账本**：离线引导身份（demo_app，属主链路）可写，
--    HTTP 身份 demo_release 只有 SELECT——页面与在途会话永远改不动候选/报告/门控运行；
-- 2) ``versioncenter`` 是**运行时权重**：demo_release 可经合法写路径
--    （决策/放量 + 幂等键）UPDATE/INSERT，配合应用层乐观锁构成原子转移；
-- 3) 权重守恒在存储层兜底：DEFERRED 约束触发器在 COMMIT 时刻校验
--    「至多一个 stable、至多一个 canary、stable+canary 权重和恒为 100」——
--    灰度转全量时两行在同一事务里互换，逐语句唯一索引会误伤，约束触发器不会。

BEGIN;

-- 1) 角色：两本账的属主（不可登录）与发布 HTTP 身份（可登录、无提权属性）。
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'evolution_owner') THEN
        CREATE ROLE evolution_owner NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'release_owner') THEN
        CREATE ROLE release_owner NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'demo_release') THEN
        CREATE ROLE demo_release LOGIN PASSWORD 'demo_release';
    ELSE
        ALTER ROLE demo_release WITH LOGIN PASSWORD 'demo_release';
    END IF;
END
$$;
ALTER ROLE demo_release NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;

-- 2) 演化证据 schema：候选 / 配对复验报告 / 轨迹对齐 / 门控运行，均为存储即文档。
CREATE SCHEMA IF NOT EXISTS evolution;

CREATE TABLE IF NOT EXISTS evolution.candidate (
    candidate_id text PRIMARY KEY,
    status text NOT NULL CHECK (status IN
        ('proposed', 'aligned', 'replayed', 'gated', 'approved', 'released', 'rejected', 'retired')),
    document jsonb NOT NULL
);

CREATE TABLE IF NOT EXISTS evolution.report (
    report_id text PRIMARY KEY,
    candidate_id text,
    side text NOT NULL CHECK (side IN ('baseline', 'candidate')),
    set_key text NOT NULL CHECK (set_key IN ('dev', 'core', 'blind', 'security')),
    document jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
-- 配对判定按 (side, set_key) 取报告；候选侧再按 candidate_id 过滤。
CREATE INDEX IF NOT EXISTS report_pairing_idx ON evolution.report (set_key, side, candidate_id);

CREATE TABLE IF NOT EXISTS evolution.alignment (
    id text PRIMARY KEY,
    candidate_id text NOT NULL,
    document jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS alignment_candidate_idx ON evolution.alignment (candidate_id, id);

CREATE TABLE IF NOT EXISTS evolution.gate_run (
    id text PRIMARY KEY,
    candidate_id text NOT NULL,
    status text NOT NULL CHECK (status IN ('pass', 'reject')),
    document jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

-- 3) 版本中心 schema：GitOps 定义列 + 运行时三列（status/revision/weight_percent）。
CREATE SCHEMA IF NOT EXISTS versioncenter;

CREATE TABLE IF NOT EXISTS versioncenter.release (
    release_id text PRIMARY KEY,
    title text NOT NULL DEFAULT '',
    status text NOT NULL CHECK (status IN
        ('draft', 'gated', 'gate_failed', 'approved', 'rejected', 'canary', 'rolled_back', 'stable', 'retired')),
    revision integer NOT NULL DEFAULT 0 CHECK (revision >= 0),
    weight_percent integer NOT NULL DEFAULT 0 CHECK (weight_percent BETWEEN 0 AND 100),
    risk_tier text NOT NULL DEFAULT 'L2' CHECK (risk_tier IN ('L1', 'L2', 'L3')),
    candidate_id text,
    baseline_release_id text REFERENCES versioncenter.release (release_id),
    assets_dir text NOT NULL DEFAULT '',
    assets_version text NOT NULL DEFAULT '',
    harness_version text NOT NULL DEFAULT '',
    canary_questions text[] NOT NULL DEFAULT '{}',
    anchors jsonb NOT NULL DEFAULT '{}'::jsonb,
    compatibility jsonb NOT NULL DEFAULT '{}'::jsonb,
    approvals jsonb NOT NULL DEFAULT '[]'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS versioncenter.release_decision (
    id text PRIMARY KEY,
    release_id text NOT NULL REFERENCES versioncenter.release (release_id),
    action text NOT NULL,
    idempotency_key text NOT NULL,
    document jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    -- 幂等重放的存储层兜底：同键二次写入撞这里，应用层转为 409/重放判定。
    UNIQUE (release_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS versioncenter.release_audit (
    id text PRIMARY KEY,
    release_id text NOT NULL REFERENCES versioncenter.release (release_id),
    action text NOT NULL,
    document jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS release_audit_target_idx ON versioncenter.release_audit (release_id, created_at DESC);

-- 4) 权重守恒的延迟约束触发器：COMMIT 时刻统一判定，允许两行在同笔事务里互换。
CREATE OR REPLACE FUNCTION versioncenter.assert_weight_conservation() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    stable_count integer;
    canary_count integer;
    total_weight integer;
BEGIN
    SELECT count(*) INTO stable_count FROM versioncenter.release WHERE status = 'stable';
    SELECT count(*) INTO canary_count FROM versioncenter.release WHERE status = 'canary';
    IF stable_count > 1 THEN
        RAISE EXCEPTION '版本中心不变量破坏：stable 发布至多一个，实测 %', stable_count
            USING ERRCODE = '42501';
    END IF;
    IF canary_count > 1 THEN
        RAISE EXCEPTION '版本中心不变量破坏：canary 发布至多一个，实测 %', canary_count
            USING ERRCODE = '42501';
    END IF;
    IF stable_count + canary_count > 0 THEN
        SELECT COALESCE(sum(weight_percent), 0) INTO total_weight
            FROM versioncenter.release WHERE status IN ('stable', 'canary');
        IF total_weight <> 100 THEN
            RAISE EXCEPTION '版本中心不变量破坏：stable+canary 权重和须为 100，实测 %', total_weight
                USING ERRCODE = '42501';
        END IF;
    END IF;
    RETURN NULL;
END
$$;

DROP TRIGGER IF EXISTS release_weight_guard ON versioncenter.release;
CREATE CONSTRAINT TRIGGER release_weight_guard
    AFTER INSERT OR UPDATE OR DELETE ON versioncenter.release
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION versioncenter.assert_weight_conservation();

-- 5) 属主与授权。
DO $$
DECLARE
    t record;
BEGIN
    FOR t IN SELECT tablename FROM pg_tables WHERE schemaname = 'evolution' LOOP
        EXECUTE format('ALTER TABLE evolution.%I OWNER TO evolution_owner', t.tablename);
    END LOOP;
    FOR t IN SELECT tablename FROM pg_tables WHERE schemaname = 'versioncenter' LOOP
        EXECUTE format('ALTER TABLE versioncenter.%I OWNER TO release_owner', t.tablename);
    END LOOP;
END
$$;
ALTER SCHEMA evolution OWNER TO evolution_owner;
ALTER SCHEMA versioncenter OWNER TO release_owner;
GRANT USAGE ON SCHEMA evolution TO evolution_owner, release_owner;
GRANT USAGE ON SCHEMA versioncenter TO release_owner;

-- 离线引导身份（属主链路 DATABASE_URL，即 demo_app）：演化证据可写，发布定义可物化。
GRANT USAGE ON SCHEMA evolution, versioncenter TO demo_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA evolution TO demo_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA versioncenter TO demo_app;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA evolution
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO demo_app;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA versioncenter
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO demo_app;

-- 发布 HTTP 身份：versioncenter 走合法写路径（CAS + 幂等），evolution 只读，
-- app.release_bundle 只读（在线运行绑定发布包锚点）。
GRANT USAGE ON SCHEMA app TO demo_release;
GRANT USAGE ON SCHEMA evolution, versioncenter TO demo_release;
GRANT SELECT ON ALL TABLES IN SCHEMA evolution TO demo_release;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA versioncenter TO demo_release;
GRANT SELECT ON app.release_bundle TO demo_release;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA evolution GRANT SELECT ON TABLES TO demo_release;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA versioncenter
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO demo_release;

COMMIT;
