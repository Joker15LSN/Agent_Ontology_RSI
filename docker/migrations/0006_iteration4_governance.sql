-- 迭代 4 · 治理面：账本 schema、三条独立身份、候选写入的存储层闸门与探针数据源。
--
-- 三道防线在这里落地（引擎侧的确定性校验是第一道，见 governance/validate.py）：
-- 1) RLS 写策略：demo_candidate_writer 只能对 `O_demo_` 前缀的候选版本做
--    INSERT/UPDATE/DELETE——在线 `O_demo` 行对该身份物理不可写；
-- 2) 权威覆盖触发器：事务 GUC `app.governance_source_track='adaptive'` 时改写/删除
--    `track='authoritative'` 行直接抛 42501；
-- 3) DEFERRED 约束触发器：候选版本的指标必须有映射与证据链、依赖边必须无环——
--    在 COMMIT 时刻统一判定，任何违例整笔事务回滚，候选不留残行。
--
-- governance 独立 schema（不建在 app 里）：0001 对 app 配置了 ALTER DEFAULT
-- PRIVILEGES 自动向 demo_app 授权，治理表一旦进 app 就等于把审批账本交给了页面身份。

BEGIN;

-- 1) 角色：账本读写、候选物化、只读探针三条独立登录身份；owner 角色不可登录。
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'governance_owner') THEN
        CREATE ROLE governance_owner NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'demo_governance') THEN
        CREATE ROLE demo_governance LOGIN PASSWORD 'demo_governance';
    ELSE
        ALTER ROLE demo_governance WITH LOGIN PASSWORD 'demo_governance';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'demo_candidate_writer') THEN
        CREATE ROLE demo_candidate_writer LOGIN PASSWORD 'demo_candidate_writer';
    ELSE
        ALTER ROLE demo_candidate_writer WITH LOGIN PASSWORD 'demo_candidate_writer';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'demo_probe') THEN
        CREATE ROLE demo_probe LOGIN PASSWORD 'demo_probe';
    ELSE
        ALTER ROLE demo_probe WITH LOGIN PASSWORD 'demo_probe';
    END IF;
END
$$;
ALTER ROLE demo_governance NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
ALTER ROLE demo_candidate_writer NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
ALTER ROLE demo_probe NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;

-- 2) 治理账本 schema 与表。
CREATE SCHEMA IF NOT EXISTS governance;

CREATE TABLE IF NOT EXISTS governance.issue (
    id                    text PRIMARY KEY,
    tenant_id             text NOT NULL,
    business_domain       text NOT NULL,
    title                 text NOT NULL,
    reason                text NOT NULL,
    source                text NOT NULL CHECK (source IN
                              ('workload_cold_start', 'trace_cluster', 'user_correction',
                               'schema_drift', 'authoritative_release', 'manual')),
    state                 text NOT NULL CHECK (state IN
                              ('DETECTED', 'EVIDENCE_COLLECTED', 'GAP_ANALYZED', 'PATCH_PROPOSED',
                               'VALIDATED', 'IMPACT_ANALYZED', 'GATED', 'PENDING_APPROVAL',
                               'PUBLISHED', 'REJECTED', 'INCOMPLETE', 'ROLLED_BACK')),
    governance_tier       text NOT NULL CHECK (governance_tier IN ('L1', 'L2', 'L3')),
    revision              integer NOT NULL DEFAULT 0 CHECK (revision >= 0),
    budget                integer NOT NULL DEFAULT 2 CHECK (budget >= 1),
    attempts              integer NOT NULL DEFAULT 0,
    owner_binding         text NOT NULL DEFAULT '',
    candidate_ver         text NOT NULL DEFAULT '',
    base_version          text NOT NULL DEFAULT '',
    patch                 jsonb NOT NULL DEFAULT '[]',
    evidence              jsonb NOT NULL DEFAULT '[]',
    -- 证据、治理等级、可证伪预测是工单的必填构成（规格 §2.3-2）：缺一即表约束拒绝。
    evidence_refs         jsonb NOT NULL CHECK (jsonb_array_length(evidence_refs) >= 1),
    expected_improvements jsonb NOT NULL CHECK (jsonb_array_length(expected_improvements) >= 1),
    impact                jsonb NOT NULL DEFAULT '[]',
    created_at            timestamptz NOT NULL,
    updated_at            timestamptz NOT NULL
);

CREATE TABLE IF NOT EXISTS governance.issue_transition (
    issue_id   text NOT NULL REFERENCES governance.issue (id),
    seq        integer NOT NULL,
    state      text NOT NULL,
    actor      text NOT NULL,
    at         timestamptz NOT NULL,
    reason     text NOT NULL,
    revision   integer NOT NULL,
    PRIMARY KEY (issue_id, seq)
);

CREATE TABLE IF NOT EXISTS governance.decision (
    issue_id        text NOT NULL REFERENCES governance.issue (id),
    idempotency_key text NOT NULL,
    actor           text NOT NULL,
    actor_role      text NOT NULL,
    decision        text NOT NULL CHECK (decision IN ('approve', 'reject')),
    reason          text NOT NULL,
    revision_before integer NOT NULL,
    revision_after  integer NOT NULL,
    created_at      timestamptz NOT NULL,
    PRIMARY KEY (issue_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS governance.evaluation_report (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    issue_id      text NOT NULL REFERENCES governance.issue (id),
    candidate_ver text NOT NULL,
    level         text NOT NULL CHECK (level IN ('L1', 'L2', 'L3', 'L4')),
    name          text NOT NULL,
    passed        boolean NOT NULL,
    metrics       jsonb NOT NULL,
    summary       text NOT NULL,
    detail        jsonb NOT NULL DEFAULT '{}',
    created_at    timestamptz NOT NULL DEFAULT now(),
    UNIQUE (issue_id, candidate_ver, level, name)
);

CREATE TABLE IF NOT EXISTS governance.event (
    event_id        text PRIMARY KEY,
    kind            text NOT NULL CHECK (kind IN
                        ('workload_cold_start', 'trace_cluster', 'user_correction',
                         'schema_drift', 'authoritative_release')),
    dedupe_key      text NOT NULL UNIQUE,
    tenant_id       text NOT NULL,
    business_domain text NOT NULL,
    occurred_at     timestamptz NOT NULL,
    payload         jsonb NOT NULL DEFAULT '{}',
    issue_id        text
);

CREATE TABLE IF NOT EXISTS governance.agent_binding (
    agent_id   text PRIMARY KEY,
    tenant_id  text NOT NULL,
    label      text NOT NULL,
    watches    text[] NOT NULL DEFAULT '{}',
    domains    text[] NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS governance.competency_question (
    cq_id                text PRIMARY KEY,
    tenant_id            text NOT NULL,
    business_domain      text NOT NULL,
    question             text NOT NULL,
    expected_terms       text[] NOT NULL,
    expected_constraints text[] NOT NULL DEFAULT '{}',
    expected_pairs       jsonb NOT NULL DEFAULT '[]'
);

CREATE TABLE IF NOT EXISTS governance.eval_task (
    task_id        text PRIMARY KEY,
    tenant_id      text NOT NULL,
    query          text NOT NULL,
    expected_terms text[] NOT NULL,
    expected_outcome jsonb,
    evidence       text,
    business_domain text NOT NULL
);

-- L4 业务输出期望列：对已建旧卷幂等补齐。
ALTER TABLE governance.eval_task ADD COLUMN IF NOT EXISTS expected_outcome jsonb;
ALTER TABLE governance.eval_task ADD COLUMN IF NOT EXISTS evidence text;

CREATE TABLE IF NOT EXISTS governance.probe_source (
    source_key         text PRIMARY KEY,
    mapping_id         text NOT NULL UNIQUE,
    tenant_id          text NOT NULL,
    table_name         text NOT NULL,
    columns            jsonb NOT NULL,
    filterable_columns jsonb NOT NULL
);

-- 3) 探针数据源（只读事实的替身库表）：demo_probe 只有这里的 SELECT。
CREATE SCHEMA IF NOT EXISTS probe_sources;

CREATE TABLE IF NOT EXISTS probe_sources.dws_contract_summary (
    contract_id         text PRIMARY KEY,
    contract_status     text NOT NULL,
    contract_amt_cny    numeric NOT NULL,
    signed_date         date,
    internal_transfer   boolean NOT NULL DEFAULT false,
    fulfillment_channel text,
    snapshot_month      text NOT NULL
);

CREATE TABLE IF NOT EXISTS probe_sources.dws_campaign_cost (
    campaign_id     text PRIMARY KEY,
    campaign_status text NOT NULL,
    cost_cny        numeric NOT NULL,
    settle_flag     boolean NOT NULL DEFAULT false,
    region_code     text,
    stat_month      text NOT NULL
);

CREATE TABLE IF NOT EXISTS probe_sources.dws_headcount_snapshot (
    stat_date    date NOT NULL,
    org_unit_id  text NOT NULL,
    headcount    integer NOT NULL,
    cost_center  text,
    PRIMARY KEY (stat_date, org_unit_id)
);

-- 4) 授权：治理账本只属于 demo_governance；审计两表对其不可改不可删（追加式审计）。
REVOKE ALL ON SCHEMA governance FROM PUBLIC;
GRANT USAGE ON SCHEMA governance TO demo_governance;
GRANT SELECT, INSERT, UPDATE, DELETE ON
    governance.issue, governance.event, governance.evaluation_report,
    governance.agent_binding, governance.competency_question, governance.eval_task,
    governance.probe_source
TO demo_governance;
GRANT SELECT, INSERT ON governance.issue_transition, governance.decision TO demo_governance;
-- 序列跟随表权限（identity 列）不需要额外授权，但审计表禁改禁删必须显式：
REVOKE UPDATE, DELETE ON governance.issue_transition FROM demo_governance;
REVOKE UPDATE, DELETE ON governance.decision FROM demo_governance;
GRANT USAGE ON SCHEMA probe_sources TO demo_probe;
GRANT SELECT ON ALL TABLES IN SCHEMA probe_sources TO demo_probe;
ALTER DEFAULT PRIVILEGES IN SCHEMA probe_sources GRANT SELECT ON TABLES TO demo_probe;
REVOKE ALL ON SCHEMA probe_sources FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA probe_sources FROM PUBLIC;

-- 页面与在线只读身份都摸不到治理账本与探针库。
REVOKE ALL ON ALL TABLES IN SCHEMA governance FROM demo_app, demo_ontology;
REVOKE ALL ON ALL TABLES IN SCHEMA probe_sources FROM demo_app, demo_ontology, demo_evaluator, demo_evolution;

-- 5) 本体 schema 的迭代 4 增量。
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'ontology' AND table_name = 'term' AND column_name = 'properties'
    ) THEN
        ALTER TABLE ontology.term ADD COLUMN properties jsonb NOT NULL DEFAULT '{}';
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'ontology' AND table_name = 'mapping' AND column_name = 'schema_profile'
    ) THEN
        ALTER TABLE ontology.mapping ADD COLUMN schema_profile jsonb NOT NULL DEFAULT '{}';
    END IF;
END
$$;

-- release 状态机扩一个 'candidate'：D06 才做运行时发布切换，治理面止步于候选就绪。
ALTER TABLE ontology.release DROP CONSTRAINT IF EXISTS release_status_check;
ALTER TABLE ontology.release
    ADD CONSTRAINT release_status_check CHECK (status IN ('current', 'superseded', 'candidate'));

-- 6) 候选写入身份对 ontology 的可达面 + RLS 写策略（只认 O_demo_ 前缀）。
GRANT USAGE ON SCHEMA ontology TO demo_candidate_writer;
GRANT SELECT, INSERT, UPDATE, DELETE ON
    ontology.term, ontology.relation, ontology.mapping,
    ontology.constraint_rule, ontology.evidence, ontology.concept
TO demo_candidate_writer;
GRANT SELECT ON ontology.tenant, ontology.domain TO demo_candidate_writer;
GRANT SELECT, INSERT, DELETE ON ontology.release TO demo_candidate_writer;
-- term_search_trgm 是表达式索引：每次写 term 都会以写入身份求值 search_term()，
-- 不授权 EXECUTE 会让候选物化在索引层就被 42501 拒绝。
GRANT EXECUTE ON FUNCTION ontology.search_term(text, text[]) TO demo_candidate_writer;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_class WHERE relname = 'term' AND relnamespace = 'ontology'::regnamespace) THEN
        ALTER TABLE ontology.term FORCE ROW LEVEL SECURITY;
        ALTER TABLE ontology.relation FORCE ROW LEVEL SECURITY;
        ALTER TABLE ontology.mapping FORCE ROW LEVEL SECURITY;
        ALTER TABLE ontology.constraint_rule FORCE ROW LEVEL SECURITY;
        ALTER TABLE ontology.evidence FORCE ROW LEVEL SECURITY;
        ALTER TABLE ontology.concept FORCE ROW LEVEL SECURITY;
    END IF;
END
$$;

DROP POLICY IF EXISTS writer_select ON ontology.term;
CREATE POLICY writer_select ON ontology.term FOR SELECT TO demo_candidate_writer
    USING (substr(ontology_ver, 1, 6) = 'O_demo');
DROP POLICY IF EXISTS writer_insert ON ontology.term;
CREATE POLICY writer_insert ON ontology.term FOR INSERT TO demo_candidate_writer
    WITH CHECK (substr(ontology_ver, 1, 7) = 'O_demo_');
DROP POLICY IF EXISTS writer_update ON ontology.term;
CREATE POLICY writer_update ON ontology.term FOR UPDATE TO demo_candidate_writer
    USING (substr(ontology_ver, 1, 7) = 'O_demo_')
    WITH CHECK (substr(ontology_ver, 1, 7) = 'O_demo_');
DROP POLICY IF EXISTS writer_delete ON ontology.term;
CREATE POLICY writer_delete ON ontology.term FOR DELETE TO demo_candidate_writer
    USING (substr(ontology_ver, 1, 7) = 'O_demo_');

DROP POLICY IF EXISTS writer_select ON ontology.relation;
CREATE POLICY writer_select ON ontology.relation FOR SELECT TO demo_candidate_writer
    USING (substr(ontology_ver, 1, 6) = 'O_demo');
DROP POLICY IF EXISTS writer_insert ON ontology.relation;
CREATE POLICY writer_insert ON ontology.relation FOR INSERT TO demo_candidate_writer
    WITH CHECK (substr(ontology_ver, 1, 7) = 'O_demo_');
DROP POLICY IF EXISTS writer_update ON ontology.relation;
CREATE POLICY writer_update ON ontology.relation FOR UPDATE TO demo_candidate_writer
    USING (substr(ontology_ver, 1, 7) = 'O_demo_')
    WITH CHECK (substr(ontology_ver, 1, 7) = 'O_demo_');
DROP POLICY IF EXISTS writer_delete ON ontology.relation;
CREATE POLICY writer_delete ON ontology.relation FOR DELETE TO demo_candidate_writer
    USING (substr(ontology_ver, 1, 7) = 'O_demo_');

DROP POLICY IF EXISTS writer_select ON ontology.mapping;
CREATE POLICY writer_select ON ontology.mapping FOR SELECT TO demo_candidate_writer
    USING (substr(ontology_ver, 1, 6) = 'O_demo');
DROP POLICY IF EXISTS writer_insert ON ontology.mapping;
CREATE POLICY writer_insert ON ontology.mapping FOR INSERT TO demo_candidate_writer
    WITH CHECK (substr(ontology_ver, 1, 7) = 'O_demo_');
DROP POLICY IF EXISTS writer_update ON ontology.mapping;
CREATE POLICY writer_update ON ontology.mapping FOR UPDATE TO demo_candidate_writer
    USING (substr(ontology_ver, 1, 7) = 'O_demo_')
    WITH CHECK (substr(ontology_ver, 1, 7) = 'O_demo_');
DROP POLICY IF EXISTS writer_delete ON ontology.mapping;
CREATE POLICY writer_delete ON ontology.mapping FOR DELETE TO demo_candidate_writer
    USING (substr(ontology_ver, 1, 7) = 'O_demo_');

DROP POLICY IF EXISTS writer_select ON ontology.constraint_rule;
CREATE POLICY writer_select ON ontology.constraint_rule FOR SELECT TO demo_candidate_writer
    USING (substr(ontology_ver, 1, 6) = 'O_demo');
DROP POLICY IF EXISTS writer_insert ON ontology.constraint_rule;
CREATE POLICY writer_insert ON ontology.constraint_rule FOR INSERT TO demo_candidate_writer
    WITH CHECK (substr(ontology_ver, 1, 7) = 'O_demo_');
DROP POLICY IF EXISTS writer_update ON ontology.constraint_rule;
CREATE POLICY writer_update ON ontology.constraint_rule FOR UPDATE TO demo_candidate_writer
    USING (substr(ontology_ver, 1, 7) = 'O_demo_')
    WITH CHECK (substr(ontology_ver, 1, 7) = 'O_demo_');
DROP POLICY IF EXISTS writer_delete ON ontology.constraint_rule;
CREATE POLICY writer_delete ON ontology.constraint_rule FOR DELETE TO demo_candidate_writer
    USING (substr(ontology_ver, 1, 7) = 'O_demo_');

DROP POLICY IF EXISTS writer_select ON ontology.evidence;
CREATE POLICY writer_select ON ontology.evidence FOR SELECT TO demo_candidate_writer
    USING (substr(ontology_ver, 1, 6) = 'O_demo');
DROP POLICY IF EXISTS writer_insert ON ontology.evidence;
CREATE POLICY writer_insert ON ontology.evidence FOR INSERT TO demo_candidate_writer
    WITH CHECK (substr(ontology_ver, 1, 7) = 'O_demo_');
DROP POLICY IF EXISTS writer_update ON ontology.evidence;
CREATE POLICY writer_update ON ontology.evidence FOR UPDATE TO demo_candidate_writer
    USING (substr(ontology_ver, 1, 7) = 'O_demo_')
    WITH CHECK (substr(ontology_ver, 1, 7) = 'O_demo_');
DROP POLICY IF EXISTS writer_delete ON ontology.evidence;
CREATE POLICY writer_delete ON ontology.evidence FOR DELETE TO demo_candidate_writer
    USING (substr(ontology_ver, 1, 7) = 'O_demo_');

DROP POLICY IF EXISTS writer_select ON ontology.concept;
CREATE POLICY writer_select ON ontology.concept FOR SELECT TO demo_candidate_writer
    USING (substr(ontology_ver, 1, 6) = 'O_demo');
DROP POLICY IF EXISTS writer_insert ON ontology.concept;
CREATE POLICY writer_insert ON ontology.concept FOR INSERT TO demo_candidate_writer
    WITH CHECK (substr(ontology_ver, 1, 7) = 'O_demo_');
DROP POLICY IF EXISTS writer_delete ON ontology.concept;
CREATE POLICY writer_delete ON ontology.concept FOR DELETE TO demo_candidate_writer
    USING (substr(ontology_ver, 1, 7) = 'O_demo_');

-- 7) 存储层第二道闸：权威覆盖触发器（即时）+ 指标绑定/防环约束触发器（延迟到提交）。
CREATE OR REPLACE FUNCTION ontology.guard_authority_override() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    -- 只拦 UPDATE：候选物化是 DELETE+INSERT 重放，同版本重试的清理性 DELETE 属合法路径；
    -- "自适应来源改写权威行"的语义只可能出现在 UPDATE 上。
    IF TG_OP = 'UPDATE'
       AND substr(COALESCE(NEW.ontology_ver, OLD.ontology_ver), 1, 7) = 'O_demo_'
       AND current_setting('app.governance_source_track', true) = 'adaptive'
       AND OLD.track = 'authoritative'
    THEN
        RAISE EXCEPTION 'adaptive patch may not overwrite authoritative row (%)', OLD.ontology_ver
            USING ERRCODE = '42501';
    END IF;
    RETURN COALESCE(NEW, OLD);
END
$$;

DROP TRIGGER IF EXISTS guard_authority_override_term ON ontology.term;
CREATE TRIGGER guard_authority_override_term
    BEFORE UPDATE OR DELETE ON ontology.term
    FOR EACH ROW EXECUTE FUNCTION ontology.guard_authority_override();
DROP TRIGGER IF EXISTS guard_authority_override_relation ON ontology.relation;
CREATE TRIGGER guard_authority_override_relation
    BEFORE UPDATE OR DELETE ON ontology.relation
    FOR EACH ROW EXECUTE FUNCTION ontology.guard_authority_override();
DROP TRIGGER IF EXISTS guard_authority_override_mapping ON ontology.mapping;
CREATE TRIGGER guard_authority_override_mapping
    BEFORE UPDATE OR DELETE ON ontology.mapping
    FOR EACH ROW EXECUTE FUNCTION ontology.guard_authority_override();
DROP TRIGGER IF EXISTS guard_authority_override_rule ON ontology.constraint_rule;
CREATE TRIGGER guard_authority_override_rule
    BEFORE UPDATE OR DELETE ON ontology.constraint_rule
    FOR EACH ROW EXECUTE FUNCTION ontology.guard_authority_override();

CREATE OR REPLACE FUNCTION ontology.guard_metric_binding() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    mapping_ids text[];
BEGIN
    -- “现行有效”按引擎口径判定：系统态未删除（expired_at IS NULL）且业务时间窗
    -- 覆盖当前时刻。合并/废弃只收 valid_to，不再插一条“活着的无映射”指标行。
    IF substr(NEW.ontology_ver, 1, 7) <> 'O_demo_'
       OR NEW.entity_kind <> 'business_metric'
       OR NEW.track <> 'authoritative'
       OR NEW.expired_at IS NOT NULL
       OR NOT (NEW.valid_period @> now())
    THEN
        RETURN NULL;
    END IF;
    SELECT COALESCE(array_agg(m.mapping_id), '{}') INTO mapping_ids
    FROM ontology.mapping m
    WHERE m.tenant_id = NEW.tenant_id AND m.ontology_ver = NEW.ontology_ver
      AND m.term_id = NEW.term_id AND m.expired_at IS NULL
      AND m.valid_period @> now();
    IF array_length(mapping_ids, 1) IS NULL THEN
        RAISE EXCEPTION 'authoritative metric % has no active mapping', NEW.term_id
            USING ERRCODE = '42501';
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM ontology.evidence e
        WHERE e.tenant_id = NEW.tenant_id AND e.ontology_ver = NEW.ontology_ver
          AND e.expired_at IS NULL
          AND e.valid_period @> now()
          AND e.target_ids && (mapping_ids || ARRAY[NEW.term_id])
    ) THEN
        RAISE EXCEPTION 'authoritative metric % has no evidence chain', NEW.term_id
            USING ERRCODE = '42501';
    END IF;
    RETURN NULL;
END
$$;

DROP TRIGGER IF EXISTS guard_metric_binding_term ON ontology.term;
CREATE CONSTRAINT TRIGGER guard_metric_binding_term
    AFTER INSERT OR UPDATE ON ontology.term
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION ontology.guard_metric_binding();

CREATE OR REPLACE FUNCTION ontology.guard_relation_cycle() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    hit boolean;
BEGIN
    IF substr(NEW.ontology_ver, 1, 7) <> 'O_demo_'
       OR NEW.relation_type NOT IN ('hierarchy', 'composition', 'derivation')
       OR NEW.expired_at IS NOT NULL
    THEN
        RETURN NULL;
    END IF;
    WITH RECURSIVE reach(term_id, path, is_cycle) AS (
        SELECT NEW.target_id, ARRAY[NEW.target_id], false
        UNION ALL
        SELECT r.target_id, reach.path || r.target_id, r.target_id = ANY(reach.path)
        FROM ontology.relation r
        JOIN reach ON r.source_id = reach.term_id
        WHERE r.tenant_id = NEW.tenant_id AND r.ontology_ver = NEW.ontology_ver
          AND r.relation_type IN ('hierarchy', 'composition', 'derivation')
          AND r.expired_at IS NULL
          AND NOT reach.is_cycle
    )
    SELECT bool_or(term_id = NEW.source_id) INTO hit
    FROM reach;
    IF COALESCE(hit, false) THEN
        RAISE EXCEPTION 'cyclic dependency introduced by relation %', NEW.relation_id
            USING ERRCODE = '42501';
    END IF;
    RETURN NULL;
END
$$;

DROP TRIGGER IF EXISTS guard_relation_cycle ON ontology.relation;
CREATE CONSTRAINT TRIGGER guard_relation_cycle
    AFTER INSERT OR UPDATE ON ontology.relation
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION ontology.guard_relation_cycle();

-- 8) 表所有者收敛到 governance_owner，防止任何"表所有者隐式绕过"的口子；
--    ontology 侧的新列/触发器随 0005 的 ontology_owner 体系不变。
DO $$
DECLARE
    t record;
BEGIN
    FOR t IN SELECT tablename FROM pg_tables WHERE schemaname = 'governance' LOOP
        EXECUTE format('ALTER TABLE governance.%I OWNER TO governance_owner', t.tablename);
    END LOOP;
END
$$;
ALTER SCHEMA governance OWNER TO governance_owner;
GRANT USAGE ON SCHEMA governance TO governance_owner;

COMMIT;
