-- 迭代 1 运行面基线：发布包锚点、Demo 场景、分区轨迹、隔离队列与观测补偿。
-- 迁移只由一次性容器执行，且可重复运行。
CREATE SCHEMA IF NOT EXISTS app;

CREATE TABLE IF NOT EXISTS app.schema_migration (
    version text PRIMARY KEY,
    applied_at timestamptz NOT NULL DEFAULT now()
);

INSERT INTO app.schema_migration (version)
VALUES ('0001_iteration1')
ON CONFLICT (version) DO NOTHING;

CREATE TABLE IF NOT EXISTS app.seed_run (
    demo_version text PRIMARY KEY,
    applied_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS app.release_bundle (    release_bundle_id text PRIMARY KEY,
    ontology_version text,
    harness_version text,
    model_version text,
    retrieval_index_version text,
    tool_registry_version text,
    data_snapshot text,
    evaluation_version text,
    user_scope_hash text
);

CREATE TABLE IF NOT EXISTS app.demo_question (
    id text PRIMARY KEY,
    prompt text NOT NULL,
    scenario text NOT NULL,
    demo_version text NOT NULL,
    bundle_id text NOT NULL REFERENCES app.release_bundle (release_bundle_id),
    script jsonb NOT NULL,
    covers_events text[] NOT NULL DEFAULT ARRAY[]::text[]
);

CREATE TABLE IF NOT EXISTS app.demo_term (
    concept_id text PRIMARY KEY,
    name text NOT NULL,
    aliases text[] NOT NULL DEFAULT ARRAY[]::text[],
    kind text NOT NULL
);

CREATE TABLE IF NOT EXISTS app.demo_mapping (
    mapping_id text PRIMARY KEY,
    concept_id text NOT NULL REFERENCES app.demo_term (concept_id),
    expression text NOT NULL,
    authority text NOT NULL CHECK (authority IN ('authoritative', 'adaptive'))
);

CREATE TABLE IF NOT EXISTS app.demo_constraint (
    constraint_id text PRIMARY KEY,
    concept_id text NOT NULL REFERENCES app.demo_term (concept_id),
    rule text NOT NULL,
    severity text NOT NULL CHECK (severity IN ('blocker', 'warning')),
    mandatory_caliber text
);

CREATE TABLE IF NOT EXISTS app.demo_contract (
    contract_id text PRIMARY KEY,
    region text NOT NULL,
    signed_year integer NOT NULL,
    amount_wan numeric (14, 2) NOT NULL,
    caliber text NOT NULL CHECK (caliber IN ('signed', 'draft')),
    owner_name text NOT NULL,
    contact_email text NOT NULL,
    employee_no text NOT NULL
);

-- 轨迹按写入月份分区；默认分区兜底，避免跨月写入失败。
CREATE TABLE IF NOT EXISTS app.trajectory (
    trace_id text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    question_id text,
    prompt text,
    answer text,
    status text NOT NULL CHECK (status IN ('succeeded', 'failed')),
    model_mode text NOT NULL,
    demo_version text,
    duration_ms integer,
    envelope jsonb NOT NULL,
    PRIMARY KEY (trace_id, created_at)
) PARTITION BY RANGE (created_at);

CREATE INDEX IF NOT EXISTS trajectory_question_idx
    ON app.trajectory (question_id, created_at DESC);

CREATE TABLE IF NOT EXISTS app.trajectory_event (
    trace_id text NOT NULL,
    created_at timestamptz NOT NULL,
    seq integer NOT NULL,
    name text NOT NULL CHECK (
        name IN (
            'ontology.browse',
            'ontology.resolve',
            'ontology.rule_applied',
            'agent.plan_created',
            'agent.plan_revised',
            'agent.team_spawned',
            'agent.tool_retry',
            'evaluation.rule_violation'
        )
    ),
    payload jsonb NOT NULL,
    PRIMARY KEY (trace_id, seq, created_at),
    FOREIGN KEY (trace_id, created_at)
        REFERENCES app.trajectory (trace_id, created_at) ON DELETE CASCADE
) PARTITION BY RANGE (created_at);

CREATE OR REPLACE FUNCTION app.ensure_partition(parent_table text, bucket timestamptz)
RETURNS text
LANGUAGE plpgsql
-- SECURITY DEFINER lets the least-privileged api role create the monthly
-- partition it needs for an insert without owning the schema.
SECURITY DEFINER
SET search_path = app, public
AS $$
DECLARE
    partition_name text;
BEGIN
    partition_name := format(
        '%s_%s',
        parent_table,
        to_date(date_trunc('month', bucket)::text, 'YYYY-MM')
    );
    EXECUTE format(
        'CREATE TABLE IF NOT EXISTS app.%I PARTITION OF app.%I FOR VALUES FROM (%L) TO (%L)',
        partition_name,
        parent_table,
        date_trunc('month', bucket),
        date_trunc('month', bucket) + interval '1 month'
    );
    RETURN partition_name;
END;
$$;

DO $$
DECLARE
    offset_month integer;
    bucket timestamptz;
BEGIN
    FOR offset_month IN -1..3 LOOP
        bucket := date_trunc('month', now()) + make_interval(months => offset_month);
        PERFORM app.ensure_partition('trajectory', bucket);
        PERFORM app.ensure_partition('trajectory_event', bucket);
    END LOOP;
END;
$$;

CREATE TABLE IF NOT EXISTS app.trajectory_default
    PARTITION OF app.trajectory DEFAULT;

CREATE TABLE IF NOT EXISTS app.trajectory_event_default
    PARTITION OF app.trajectory_event DEFAULT;

-- 缺锚点或契约不合规的轨迹进入隔离队列，不污染可检索轨迹。
CREATE TABLE IF NOT EXISTS app.trace_quarantine (
    id bigserial PRIMARY KEY,
    trace_id text,
    reason text NOT NULL,
    document jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

-- 观测导出失败时的持久补偿队列，保存 OTLP/JSON 形态的 Span 批次。
CREATE TABLE IF NOT EXISTS app.observation_spool (
    id bigserial PRIMARY KEY,
    trace_id text,
    payload jsonb NOT NULL,
    status text NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'flushed', 'discarded')),
    attempts integer NOT NULL DEFAULT 0,
    last_error text,
    created_at timestamptz NOT NULL DEFAULT now(),
    flushed_at timestamptz
);

CREATE INDEX IF NOT EXISTS observation_spool_pending_idx
    ON app.observation_spool (status, id)
    WHERE status = 'pending';

-- api 角色只拿到运行所需的最小权限：读写数据，不拥有 schema。
GRANT USAGE ON SCHEMA app TO demo_app;
GRANT EXECUTE ON FUNCTION app.ensure_partition (text, timestamptz) TO demo_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA app TO demo_app;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA app TO demo_app;
ALTER DEFAULT PRIVILEGES IN SCHEMA app
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO demo_app;
ALTER DEFAULT PRIVILEGES IN SCHEMA app
    GRANT USAGE, SELECT ON SEQUENCES TO demo_app;
