-- 迭代 8 · 持久化调度与 Evolution Supervisor：scheduler 任务/步骤/扣费/审批账本。
--
-- 这是**离线进化事实 + 在线受控受理**的混合账本，边界与迭代 6/7 同一取向：
-- 1) 任务受理（追加一条 queued）、跨域双 Owner 审批、发布/安全回滚是页面身份 demo_release
--    能走的**受控写**——审批与回滚都带 expected_revision 乐观锁，列级授权把"会改变运行时账本"
--    的字段（轮次、扣费、快照/发布绑定、租约）留在只有离线身份 demo_evolution 能写的列上；
-- 2) 每个角色节点带唯一 idempotency_key、每笔离线扣费带唯一 charge 键：Worker 重启或容器故障
--    恢复后重放同一候选只会 UPDATE 到同一行（ON CONFLICT），严禁重复扣费或重复发布；
-- 3) 模拟时钟不落在这张表里——clock_now 取受信服务端配置 / 离线 --at，请求侧无法自带时刻，
--    因此 last_checkpoint / budget 判定读的是 scheduler.setting（只有引导/离线进程写）。
-- 迁移幂等，旧卷重放即可补齐。

BEGIN;

CREATE SCHEMA IF NOT EXISTS scheduler;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'scheduler_owner') THEN
        CREATE ROLE scheduler_owner NOLOGIN;
    END IF;
END
$$;

-- 任务行：状态机 queued → running → awaiting_approval → canary_observing → completed
-- （paused_budget / failed / rolled_back 旁路，见 contracts.JOB_TRANSITIONS）。
-- document 存投影后的步骤/审批/灰度/L4 DAG/跨域对齐说明；轮次与扣费刻意落成**列**，
-- 由离线身份写，在线身份即便改得动 document 也抬不动 round_count / tokens_spent。
CREATE TABLE IF NOT EXISTS scheduler.job (
    job_id text PRIMARY KEY,
    kind text NOT NULL CHECK (kind IN ('regular_batch', 'high_priority_event', 'cross_domain_roi_demo')),
    priority text NOT NULL DEFAULT 'regular' CHECK (priority IN ('regular', 'high')),
    status text NOT NULL CHECK (status IN (
        'queued', 'running', 'awaiting_approval', 'canary_observing',
        'completed', 'paused_budget', 'failed', 'rolled_back')),
    trigger_reason text NOT NULL DEFAULT '',
    idempotency_key text NOT NULL UNIQUE,
    round_count integer NOT NULL DEFAULT 0,
    max_rounds integer NOT NULL DEFAULT 8,
    tokens_spent bigint NOT NULL DEFAULT 0,
    snapshot_version text NOT NULL DEFAULT '',
    release_bundle_id text NOT NULL DEFAULT '',
    tenant text NOT NULL DEFAULT '',
    subject text NOT NULL DEFAULT '',
    revision integer NOT NULL DEFAULT 0,
    document jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    -- 常驻 Worker 领取与失联回收依据（与 counterfactual.run 心跳同款）。
    lease_worker text NOT NULL DEFAULT '',
    heartbeat_at timestamptz
);

CREATE INDEX IF NOT EXISTS scheduler_job_queue_idx ON scheduler.job (status, priority, created_at);
CREATE INDEX IF NOT EXISTS scheduler_job_kind_idx ON scheduler.job (kind, created_at DESC);

-- 角色步骤行：每 (job, role, attempt) 一行，UNIQUE(idempotency_key) 是重试幂等的存储层兜底——
-- 同一步重放读到同一行，绝不重复计一次副作用。
CREATE TABLE IF NOT EXISTS scheduler.step (
    step_id text PRIMARY KEY,
    job_id text NOT NULL REFERENCES scheduler.job (job_id) ON DELETE CASCADE,
    role text NOT NULL CHECK (role IN (
        'observer', 'diagnosis', 'ontology_evolver', 'harness_evolver',
        'evaluation', 'critic', 'release_controller')),
    status text NOT NULL CHECK (status IN ('pending', 'running', 'done', 'failed', 'skipped')),
    attempt integer NOT NULL DEFAULT 0,
    idempotency_key text NOT NULL UNIQUE,
    document jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS scheduler_step_job_idx ON scheduler.step (job_id, role, attempt);

-- 离线扣费记录：一次进化预算的每轮扣费各自一把键，UNIQUE 键即"同一扣费只生效一次"。
-- 页面身份对这张表只有 SELECT：重复扣费在库层就不可能由请求触发。
CREATE TABLE IF NOT EXISTS scheduler.charge (
    charge_id text PRIMARY KEY,
    job_id text NOT NULL REFERENCES scheduler.job (job_id) ON DELETE CASCADE,
    idempotency_key text NOT NULL UNIQUE,
    round_idx integer NOT NULL,
    tokens bigint NOT NULL,
    document jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS scheduler_charge_job_idx ON scheduler.charge (job_id, round_idx);

-- 跨域审批行：按 (job, domain) 唯一，双 Owner 两签才够放行；UNIQUE(idempotency_key) 支撑
-- 同键重放读到同一判定，同键换体/异身份复用由 ledger 先验身份再比体。
CREATE TABLE IF NOT EXISTS scheduler.approval (
    approval_id text PRIMARY KEY,
    job_id text NOT NULL REFERENCES scheduler.job (job_id) ON DELETE CASCADE,
    domain text NOT NULL,
    required_role text NOT NULL,
    status text NOT NULL CHECK (status IN ('pending', 'approved', 'rejected')),
    actor jsonb NOT NULL DEFAULT '{}'::jsonb,
    reason text NOT NULL DEFAULT '',
    decided_at timestamptz,
    idempotency_key text NOT NULL UNIQUE,
    document jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS scheduler_approval_job_domain_idx ON scheduler.approval (job_id, domain);

-- 审计：调度受理、审批、发布推进、一键回滚都留一条不可抹的操作事实（追加式）。
CREATE TABLE IF NOT EXISTS scheduler.audit (
    audit_id text PRIMARY KEY,
    job_id text NOT NULL DEFAULT '',
    release_id text NOT NULL DEFAULT '',
    action text NOT NULL,
    actor jsonb NOT NULL DEFAULT '{}'::jsonb,
    document jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS scheduler_audit_job_idx ON scheduler.audit (job_id, created_at);

-- 服务端调度配置：预算上限、告警阈值、上次 Checkpoint、累计有效轨迹、四域题库规模等。
-- 只有引导链与离线进程写（demo_evolution / postgres），在线身份仅 SELECT——模拟时钟判定
-- 的输入因此不能被请求侧改写（与评测面"会话级时钟"缺陷同一收口）。
CREATE TABLE IF NOT EXISTS scheduler.setting (
    key text PRIMARY KEY,
    value jsonb NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);

DO $$
DECLARE
    t record;
BEGIN
    FOR t IN SELECT tablename FROM pg_tables WHERE schemaname = 'scheduler' LOOP
        EXECUTE format('ALTER TABLE scheduler.%I OWNER TO scheduler_owner', t.tablename);
    END LOOP;
END
$$;
ALTER SCHEMA scheduler OWNER TO scheduler_owner;
GRANT USAGE ON SCHEMA scheduler TO scheduler_owner, demo_evolution, demo_release, demo_app;

-- 离线写侧（常驻 Worker / 引导链）：唯一持有全量 DML 的身份——步骤、扣费、轮次、租约、
-- 配置都只由它推进。
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA scheduler TO demo_evolution;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA scheduler
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO demo_evolution;

-- 在线读侧（api / 工作台身份）：默认只有 SELECT——页面无法自改账本。
GRANT SELECT ON ALL TABLES IN SCHEMA scheduler TO demo_release, demo_app;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA scheduler
    GRANT SELECT ON TABLES TO demo_release, demo_app;

-- 在线受控写：
--   * 受理入口——demo_release 可向 scheduler.job 追加一条 queued（字段全由服务端生成）；
--   * 跨域审批——demo_release 可向 scheduler.approval 追加签批行，并对 scheduler.job 做
--     **列级** UPDATE 走乐观锁（仅 status/revision/updated_at/document），够不到
--     round_count / tokens_spent / snapshot_version / release_bundle_id / lease_worker；
--   * 审计与配置只追加/只读，扣费与步骤表对在线身份完全不可写。
GRANT INSERT ON scheduler.job, scheduler.approval, scheduler.audit TO demo_release;
GRANT UPDATE (status, revision, updated_at, document) ON scheduler.job TO demo_release;
GRANT UPDATE (status, actor, reason, decided_at, document) ON scheduler.approval TO demo_release;

COMMIT;
