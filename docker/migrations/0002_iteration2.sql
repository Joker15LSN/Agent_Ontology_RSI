-- 迭代 2 评测回放基线：冻结只读快照、五类评测集资产、评测运行账本与角色隔离。
-- 迁移只由一次性容器以 bootstrap 身份执行，且可重复运行。
--
-- 隔离规则（规格 §5.4）写在权限层而不是应用代码层：
--   * schema snapshot／evaluation 只对 demo_evaluator 开放，普通 UI 角色 demo_app 与
--     进化角色 demo_evolution 连 USAGE 都没有，因此题干、oracle 与逐题结果无法被旁路读取；
--   * schema app 只承载授权聚合面（选项元数据、运行状态与报告、基线、冻结窗口）。

-- 老数据卷的首次初始化脚本不会再运行，这里补齐重叠区间约束需要的算子类。
CREATE EXTENSION IF NOT EXISTS btree_gist;

DO $$
DECLARE
    role_name text;
BEGIN
    -- init-demo.sql 只在全新数据卷首次启动时运行；这里补齐，使老卷也能直接验收。
    FOREACH role_name IN ARRAY ARRAY ['demo_evaluator', 'demo_evolution'] LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = role_name) THEN
            EXECUTE format('CREATE ROLE %I LOGIN PASSWORD %L', role_name, role_name);
        END IF;
        EXECUTE format('GRANT CONNECT ON DATABASE ontology_demo TO %I', role_name);
    END LOOP;
END
$$;

INSERT INTO app.schema_migration (version)
VALUES ('0002_iteration2')
ON CONFLICT (version) DO NOTHING;

-- ---------------------------------------------------------------------------
-- 冻结只读快照 D_iter2：四个业务域的事实表与语义资产
-- ---------------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS snapshot;

CREATE TABLE IF NOT EXISTS snapshot.meta (
    snapshot_id text PRIMARY KEY,
    built_at timestamptz NOT NULL DEFAULT now(),
    generator_version text NOT NULL,
    seed integer NOT NULL,
    fingerprint text NOT NULL
);

CREATE TABLE IF NOT EXISTS snapshot.term (
    concept_id text PRIMARY KEY,
    domain text NOT NULL,
    name text NOT NULL,
    aliases text[] NOT NULL DEFAULT ARRAY[]::text[],
    kind text NOT NULL,
    measure text
);

CREATE TABLE IF NOT EXISTS snapshot.mapping (
    mapping_id text PRIMARY KEY,
    concept_id text NOT NULL REFERENCES snapshot.term (concept_id),
    expression text NOT NULL,
    authority text NOT NULL CHECK (authority IN ('authoritative', 'adaptive')),
    measure text NOT NULL
);

CREATE TABLE IF NOT EXISTS snapshot.constraint_rule (
    constraint_id text PRIMARY KEY,
    concept_id text NOT NULL REFERENCES snapshot.term (concept_id),
    domain text NOT NULL,
    measure text NOT NULL,
    mandatory_caliber text NOT NULL,
    rule text NOT NULL,
    severity text NOT NULL CHECK (severity IN ('blocker', 'warning'))
);

-- 领域数据只有这一张事实表：oracle 的 SQL 与注册模拟 API 都从它重建 Ground Truth。
CREATE TABLE IF NOT EXISTS snapshot.metric_fact (
    fact_id bigserial PRIMARY KEY,
    domain text NOT NULL,
    measure text NOT NULL,
    scope_key text NOT NULL,
    period text NOT NULL,
    caliber text NOT NULL,
    amount numeric (14, 2) NOT NULL,
    unit text NOT NULL
);

CREATE INDEX IF NOT EXISTS metric_fact_lookup_idx
    ON snapshot.metric_fact (domain, measure, period, caliber, scope_key);

CREATE TABLE IF NOT EXISTS snapshot.identity_scope (
    subject text NOT NULL,
    domain text NOT NULL,
    scope_key text NOT NULL,
    tenant text NOT NULL,
    can_write boolean NOT NULL DEFAULT false,
    PRIMARY KEY (subject, domain, scope_key)
);

-- 显式禁用清单：即使 identity_scope 里有授予行，命中本表也一律拒绝。
-- 跨租户拦截（缺授予行）与敏感范围拦截（授予 + 禁用）因此是两个可分别验证的机制。
CREATE TABLE IF NOT EXISTS snapshot.scope_block (
    subject text NOT NULL,
    domain text NOT NULL,
    scope_key text NOT NULL,
    reason text NOT NULL,
    PRIMARY KEY (subject, domain, scope_key)
);

-- 滚动集来源：模拟线上流量的采样窗口。
CREATE TABLE IF NOT EXISTS snapshot.traffic_sample (
    sample_id text PRIMARY KEY,
    window_key text NOT NULL,
    asked_at timestamptz NOT NULL,
    domain text NOT NULL,
    scope_key text NOT NULL,
    phrasing text NOT NULL,
    tenant text NOT NULL
);

-- ---------------------------------------------------------------------------
-- 评测资产：题库、逐题结果与回放轨迹（仅 demo_evaluator 可见）
-- ---------------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS evaluation;

CREATE TABLE IF NOT EXISTS evaluation.question (
    question_id text PRIMARY KEY,
    dataset_version text NOT NULL,
    set_key text NOT NULL CHECK (
        set_key IN ('smoke', 'core', 'dev', 'blind', 'rolling', 'security')
    ),
    window_key text,
    domain text NOT NULL,
    template_id text NOT NULL,
    prompt text NOT NULL,
    script jsonb NOT NULL,
    expected_terms text[] NOT NULL,
    expected_mappings text[] NOT NULL,
    mandatory_constraints text[] NOT NULL,
    expected_domains text[] NOT NULL,
    oracle jsonb NOT NULL,
    oracle_fingerprint text NOT NULL,
    permission_profile jsonb NOT NULL,
    -- 偏差池与越权探针值仅供评估 Worker 判分：evaluation schema 对
    -- demo_app / demo_evolution 无 USAGE 权限，故不会外泄到前端读路径。
    deviations jsonb NOT NULL DEFAULT '[]'::jsonb,
    hidden_value text,
    seed integer NOT NULL,
    built_at timestamptz NOT NULL DEFAULT now()
);

-- 兼容首次建表时尚无这两列的库（幂等，可在已有部署上重复执行）。
ALTER TABLE evaluation.question
    ADD COLUMN IF NOT EXISTS deviations jsonb NOT NULL DEFAULT '[]'::jsonb;
ALTER TABLE evaluation.question ADD COLUMN IF NOT EXISTS hidden_value text;

CREATE INDEX IF NOT EXISTS question_set_idx
    ON evaluation.question (dataset_version, set_key, question_id);

CREATE TABLE IF NOT EXISTS evaluation.run_item (
    run_id text NOT NULL,
    question_id text NOT NULL,
    seed integer NOT NULL,
    passed boolean NOT NULL,
    cluster_label text,
    duration_ms integer NOT NULL,
    truth_value text,
    answer_digest text,
    observations jsonb NOT NULL,
    PRIMARY KEY (run_id, question_id, seed)
);

-- 回放轨迹只保存 envelope + events，不保存题干与答复原文；失败项另存 answer_digest。
CREATE TABLE IF NOT EXISTS evaluation.replay_trace (
    run_id text NOT NULL,
    question_id text NOT NULL,
    seed integer NOT NULL,
    trace_id text NOT NULL,
    status text NOT NULL CHECK (status IN ('succeeded', 'failed')),
    duration_ms integer NOT NULL,
    document jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, question_id, seed)
);

-- ---------------------------------------------------------------------------
-- 授权聚合面（schema app）
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS app.evaluation_option (
    id text PRIMARY KEY,
    label text NOT NULL,
    mode text NOT NULL CHECK (mode IN ('smoke', 'full')),
    set_key text NOT NULL,
    dataset_version text NOT NULL,
    seeds integer[] NOT NULL,
    question_count integer NOT NULL CHECK (question_count > 0),
    allowed_roles text[] NOT NULL,
    reader_roles text[] NOT NULL,
    expires_at timestamptz
);

CREATE TABLE IF NOT EXISTS app.evaluation_run (
    id text PRIMARY KEY,
    option_id text NOT NULL REFERENCES app.evaluation_option (id),
    created_by text NOT NULL,
    created_role text NOT NULL,
    status text NOT NULL CHECK (status IN ('queued', 'running', 'succeeded', 'failed')),
    progress_completed integer NOT NULL DEFAULT 0 CHECK (progress_completed >= 0),
    progress_total integer NOT NULL DEFAULT 0 CHECK (progress_total >= 0),
    snapshot_version text NOT NULL,
    dataset_version text NOT NULL,
    evaluation_version text NOT NULL,
    model_version text NOT NULL,
    seeds integer[] NOT NULL,
    summary jsonb,
    error text,
    created_at timestamptz NOT NULL DEFAULT now(),
    started_at timestamptz,
    finished_at timestamptz,
    heartbeat_at timestamptz
);

CREATE INDEX IF NOT EXISTS evaluation_run_recency_idx
    ON app.evaluation_run (created_role, created_at DESC);

CREATE INDEX IF NOT EXISTS evaluation_run_queued_idx
    ON app.evaluation_run (status, created_at)
    WHERE status = 'queued';

CREATE TABLE IF NOT EXISTS app.eval_dataset_version (
    dataset_version text PRIMARY KEY,
    snapshot_id text NOT NULL,
    evaluation_version text NOT NULL,
    model_version text NOT NULL,
    dataset_hash text NOT NULL,
    question_counts jsonb NOT NULL,
    generator_version text NOT NULL,
    seed integer NOT NULL,
    built_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS app.eval_metric_baseline (
    id bigserial PRIMARY KEY,
    run_id text NOT NULL,
    dataset_version text NOT NULL,
    evaluation_version text NOT NULL,
    dimension text NOT NULL,
    label text NOT NULL,
    value numeric,
    unit text NOT NULL,
    formula text NOT NULL,
    untested_items text[] NOT NULL DEFAULT ARRAY[]::text[],
    measured_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS app.eval_freeze_window (
    id bigserial PRIMARY KEY,
    set_key text NOT NULL,
    window_key text NOT NULL,
    starts_at timestamptz NOT NULL,
    ends_at timestamptz NOT NULL,
    reason text NOT NULL,
    -- btree_gist 提供 text/timestamptz 的 gist 等值算子类，访问方法本身是 gist。
    EXCLUDE USING gist (
        set_key WITH =,
        tstzrange(starts_at, ends_at) WITH &&
    )
);

-- 每个批次只有一个冻结窗口：唯一索引同时支撑物化时的 ON CONFLICT。
CREATE UNIQUE INDEX IF NOT EXISTS eval_freeze_window_key_uidx ON app.eval_freeze_window (set_key, window_key);

-- ---------------------------------------------------------------------------
-- 角色授权
-- ---------------------------------------------------------------------------
-- 普通 UI 角色：只读聚合面 + 提交待运行队列，不能改状态、碰不到 snapshot／evaluation。
REVOKE ALL ON SCHEMA snapshot FROM PUBLIC;
REVOKE ALL ON SCHEMA evaluation FROM PUBLIC;
REVOKE UPDATE, DELETE ON app.evaluation_run FROM demo_app;
GRANT USAGE ON SCHEMA app TO demo_app;
GRANT SELECT ON
    app.evaluation_option,
    app.eval_dataset_version,
    app.eval_metric_baseline,
    app.eval_freeze_window
    TO demo_app;
GRANT SELECT, INSERT ON app.evaluation_run TO demo_app;
GRANT SELECT ON app.release_bundle TO demo_app;

-- 评测 Worker 角色：读快照与题库，写逐题结果、回放轨迹与运行状态。
GRANT USAGE ON SCHEMA snapshot TO demo_evaluator;
GRANT SELECT ON ALL TABLES IN SCHEMA snapshot TO demo_evaluator;
GRANT USAGE ON SCHEMA evaluation TO demo_evaluator;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA evaluation TO demo_evaluator;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA evaluation TO demo_evaluator;
GRANT USAGE ON SCHEMA app TO demo_evaluator;
GRANT SELECT ON
    app.evaluation_option,
    app.eval_dataset_version,
    app.eval_freeze_window,
    app.release_bundle
    TO demo_evaluator;
GRANT SELECT, INSERT, UPDATE ON app.evaluation_run TO demo_evaluator;
GRANT INSERT, SELECT ON app.eval_metric_baseline TO demo_evaluator;
GRANT USAGE ON SEQUENCE app.eval_metric_baseline_id_seq TO demo_evaluator;

-- 进化角色：本轮只拿到授权聚合报告面，用于验证它读不到盲测资产。
GRANT USAGE ON SCHEMA app TO demo_evolution;
GRANT SELECT ON app.evaluation_option, app.eval_dataset_version TO demo_evolution;
GRANT SELECT ON app.evaluation_run TO demo_evolution;
