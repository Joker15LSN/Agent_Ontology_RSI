-- 迭代 3：企业经营本体的独立 Schema、双时态约束与行级安全。
--
-- 为什么要独立 Schema：0001 在 app 上执行了
-- `ALTER DEFAULT PRIVILEGES IN SCHEMA app GRANT SELECT,INSERT,UPDATE,DELETE ... TO demo_app`，
-- 任何落在 app 里的新表都会自动获得页面身份的 DML 权限。本体是只读资产，一旦建在 app 里，
-- 工作台身份就能改写权威口径。因此这里用 ontology schema + ontology_owner 所有者 +
-- demo_ontology 只读身份三层隔离，并只把 SELECT 授给 demo_ontology。
-- 与其他迁移一样按文件名排序执行且幂等，旧卷重放即可补齐。

CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS btree_gist;
CREATE EXTENSION IF NOT EXISTS pg_trgm;

-- 1) 角色：owner 是不可登录的所有者，reader 是 api/mcp 容器唯一的本体身份。
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ontology_owner') THEN
        CREATE ROLE ontology_owner NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'demo_ontology') THEN
        CREATE ROLE demo_ontology LOGIN PASSWORD 'demo_ontology';
    ELSE
        ALTER ROLE demo_ontology WITH LOGIN PASSWORD 'demo_ontology';
    END IF;
    -- 最小权限：不建库、不建角色、不复制、不绕过行级安全。
    ALTER ROLE demo_ontology NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
END
$$;

CREATE SCHEMA IF NOT EXISTS ontology;

-- 1a) 本体资产的所有者必须是 schema 所有者，而不只是表所有者。
--
-- 为什么：PostgreSQL 执行外键的引用完整性检查时，是以"被引用表的所有者"身份去解析
-- `ONLY ontology.tenant` 这一行的，而不是以发起写入的会话身份。若 schema 归 postgres 而表归
-- ontology_owner，那么 ontology_owner 在 nspacl 里没有 USAGE（下面第 7 步把 PUBLIC 全撤了），
-- 于是即便是超级用户执行 INSERT，也会在 concept_tenant_id_fkey 上得到
-- "permission denied for schema ontology"。把 schema 一并转给 ontology_owner，让"表所有者"
-- 与"库所有者"是同一个不可登录角色，外键检查与后续 REVOKE 才彼此自洽。
ALTER SCHEMA ontology OWNER TO ontology_owner;

-- 1b) 检索文本的物化表达式。
--
-- 为什么要一个函数而不是直接写表达式索引：pg_trgm 的三元组索引必须建在 IMMUTABLE 表达式上，
-- 而 array_to_string(text[], text) 因为带排序规则参数被标记为 STABLE，直接建索引会报
-- "functions in index expression must be marked IMMUTABLE"。这里把 name 与 aliases 的拼接
-- 收敛成一个显式声明 IMMUTABLE 的 SQL 函数：对纯 text 数组它只做字节级连接，不依赖任何
-- 会话设置或排序规则比较，因此结论是确定的。装载器与读取侧都调用同一个函数，
-- 索引、查询和内存适配器因此检索的是同一份文本，不会各算各的。
CREATE OR REPLACE FUNCTION ontology.search_term(name text, aliases text[])
RETURNS text
LANGUAGE sql
IMMUTABLE
PARALLEL SAFE
AS $$
    SELECT coalesce(name, '') || ' ' || array_to_string(coalesce(aliases, '{}'), ' ')
$$;

REVOKE ALL ON FUNCTION ontology.search_term(text, text[]) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ontology.search_term(text, text[]) TO demo_ontology;

-- 2) 目录与版本锚点。release 是本接口唯一的版本来源：读取侧只认 status='current' 的那一行，
--    请求参数里没有任何字段可以指定版本，版本因此不可能被读者左右。
CREATE TABLE IF NOT EXISTS ontology.tenant (
    tenant_id text PRIMARY KEY,
    label     text NOT NULL
);

CREATE TABLE IF NOT EXISTS ontology.domain (
    code  text PRIMARY KEY,
    label text NOT NULL
);

CREATE TABLE IF NOT EXISTS ontology.release (
    ontology_ver      text PRIMARY KEY,
    status            text NOT NULL CHECK (status IN ('current', 'superseded')),
    release_bundle_id text,
    seeded_at         timestamptz NOT NULL DEFAULT now()
);

-- 只允许一个当前版本：读取侧的版本锚点是单点，不存在"最新一行"这种歧义。
CREATE UNIQUE INDEX IF NOT EXISTS release_current_once
    ON ontology.release (status) WHERE (status = 'current');

-- 3) 概念标识表。Term 在双轨下同一个 term_id 会有权威／自适应两行，无法用
--    (tenant_id, ontology_ver, term_id) 作唯一键；Relation 与 Mapping 又必须把端点
--    钉在"同一租户 + 同一版本"的概念上。concept 就是把这三列抽出来的身份表，
--    让跨租户建链、跨版本引用在数据库层直接成为外键违例。
CREATE TABLE IF NOT EXISTS ontology.concept (
    tenant_id       text NOT NULL REFERENCES ontology.tenant (tenant_id),
    ontology_ver    text NOT NULL REFERENCES ontology.release (ontology_ver),
    term_id         text NOT NULL,
    business_domain text NOT NULL REFERENCES ontology.domain (code),
    entity_kind     text NOT NULL CHECK (entity_kind IN
                        ('business_object', 'business_attribute', 'business_metric', 'domain_concept')),
    PRIMARY KEY (tenant_id, ontology_ver, term_id)
);

-- 4) 五类资产表：双时态闭开区间 + 版本 + 租户 + 域 + ACL 标签。
CREATE TABLE IF NOT EXISTS ontology.term (
    row_id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id       text NOT NULL,
    ontology_ver    text NOT NULL,
    term_id         text NOT NULL,
    business_domain text NOT NULL,
    name            text NOT NULL,
    aliases         text[] NOT NULL DEFAULT '{}',
    entity_kind     text NOT NULL CHECK (entity_kind IN
                        ('business_object', 'business_attribute', 'business_metric', 'domain_concept')),
    description     text NOT NULL DEFAULT '',
    track           text NOT NULL CHECK (track IN ('authoritative', 'adaptive')),
    governance_tier text NOT NULL CHECK (governance_tier IN
                        ('L1_ADAPTIVE', 'L2_CONTROLLED', 'L3_AUTHORITATIVE')),
    owner_role      text NOT NULL DEFAULT '',
    acl_tags        text[] NOT NULL DEFAULT '{}',
    embedding       vector(384) NOT NULL,
    valid_period    tstzrange NOT NULL CHECK (NOT isempty(valid_period) AND upper_inc(valid_period) = false),
    created_at      timestamptz NOT NULL,
    expired_at      timestamptz,
    FOREIGN KEY (tenant_id, ontology_ver, term_id)
        REFERENCES ontology.concept (tenant_id, ontology_ver, term_id),
    -- 同一租户 + 同一版本 + 同一轨道内，一个概念的有效业务区间不得重叠；未废弃的行才参与排他。
    -- tenant_id 必须进排他键：两个租户各自定义同名 term 是合法的跨租户事实，
    -- 少了这一列，北辰集团的"合同额"会和华云的"合同额"互相判为重复数据。
    EXCLUDE USING gist (
        tenant_id WITH =,
        term_id WITH =,
        ontology_ver WITH =,
        track WITH =,
        valid_period WITH &&
    ) WHERE (expired_at IS NULL),
    CHECK (expired_at IS NULL OR expired_at > created_at)
);

CREATE TABLE IF NOT EXISTS ontology.relation (
    row_id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id       text NOT NULL,
    ontology_ver    text NOT NULL,
    relation_id     text NOT NULL,
    source_id       text NOT NULL,
    target_id       text NOT NULL,
    relation_type   text NOT NULL CHECK (relation_type IN
                        ('association', 'hierarchy', 'composition', 'equivalence', 'derivation')),
    label           text NOT NULL,
    track           text NOT NULL CHECK (track IN ('authoritative', 'adaptive')),
    business_domain text NOT NULL,
    properties      jsonb NOT NULL DEFAULT '{}',
    evidence_ids    text[] NOT NULL DEFAULT '{}',
    acl_tags        text[] NOT NULL DEFAULT '{}',
    valid_period    tstzrange NOT NULL CHECK (NOT isempty(valid_period) AND upper_inc(valid_period) = false),
    created_at      timestamptz NOT NULL,
    expired_at      timestamptz,
    UNIQUE (tenant_id, ontology_ver, track, relation_id),
    -- 端点必须落在同租户、同版本的概念上：跨租户建链在这里就是外键违例。
    FOREIGN KEY (tenant_id, ontology_ver, source_id)
        REFERENCES ontology.concept (tenant_id, ontology_ver, term_id),
    FOREIGN KEY (tenant_id, ontology_ver, target_id)
        REFERENCES ontology.concept (tenant_id, ontology_ver, term_id),
    CHECK (expired_at IS NULL OR expired_at > created_at)
);

CREATE TABLE IF NOT EXISTS ontology.mapping (
    row_id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id        text NOT NULL,
    ontology_ver     text NOT NULL,
    mapping_id       text NOT NULL,
    term_id          text NOT NULL,
    business_domain  text NOT NULL,
    source_type      text NOT NULL CHECK (source_type IN
                        ('metric_platform_api', 'sql_table', 'business_api', 'doc_kb')),
    physical_ref     text NOT NULL,
    aggregation_expr text,
    join_paths       jsonb NOT NULL DEFAULT '[]',
    grain            text CHECK (grain IN
                        ('daily', 'monthly', 'quarterly', 'yearly', 'snapshot', 'event')),
    priority         integer NOT NULL DEFAULT 100 CHECK (priority BETWEEN 0 AND 1000),
    title            text NOT NULL DEFAULT '',
    description      text NOT NULL DEFAULT '',
    track            text NOT NULL CHECK (track IN ('authoritative', 'adaptive')),
    evidence_ids     text[] NOT NULL DEFAULT '{}',
    acl_tags         text[] NOT NULL DEFAULT '{}',
    valid_period     tstzrange NOT NULL CHECK (NOT isempty(valid_period) AND upper_inc(valid_period) = false),
    created_at       timestamptz NOT NULL,
    expired_at       timestamptz,
    UNIQUE (tenant_id, ontology_ver, track, mapping_id),
    FOREIGN KEY (tenant_id, ontology_ver, term_id)
        REFERENCES ontology.concept (tenant_id, ontology_ver, term_id),
    CHECK (expired_at IS NULL OR expired_at > created_at)
);

-- 业务规则／统计口径／权限边界。target_ids 是数组，跨两时态的目标存在性无法用外键表达，
-- 因此由装载器不变量与 ontology-verify 的 SQL 断言共同把关（见 docs/architecture.md）。
CREATE TABLE IF NOT EXISTS ontology.constraint_rule (
    row_id                bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id             text NOT NULL,
    ontology_ver          text NOT NULL,
    constraint_id         text NOT NULL,
    business_domain       text NOT NULL,
    target_ids            text[] NOT NULL CHECK (cardinality(target_ids) > 0),
    constraint_type       text NOT NULL CHECK (constraint_type IN
                            ('metric_caliber', 'filter_predicate', 'time_grain', 'org_scope', 'permission_boundary')),
    natural_language_rule text NOT NULL,
    executable_predicate  text,
    severity              text NOT NULL CHECK (severity IN ('HARD_INVARIANT', 'SOFT_GUIDANCE')),
    priority              integer NOT NULL DEFAULT 100,
    title                 text NOT NULL DEFAULT '',
    description           text NOT NULL DEFAULT '',
    track                 text NOT NULL CHECK (track IN ('authoritative', 'adaptive')),
    evidence_ids          text[] NOT NULL DEFAULT '{}',
    acl_tags              text[] NOT NULL DEFAULT '{}',
    valid_period          tstzrange NOT NULL CHECK (NOT isempty(valid_period) AND upper_inc(valid_period) = false),
    created_at            timestamptz NOT NULL,
    expired_at            timestamptz,
    UNIQUE (tenant_id, ontology_ver, track, constraint_id),
    CHECK (expired_at IS NULL OR expired_at > created_at)
);

-- 证据层：权威来源指针 + 可执行只读探针 + TTL，防数据漂移。
CREATE TABLE IF NOT EXISTS ontology.evidence (
    row_id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id       text NOT NULL,
    ontology_ver    text NOT NULL,
    evidence_id     text NOT NULL,
    business_domain text NOT NULL,
    target_ids      text[] NOT NULL CHECK (cardinality(target_ids) > 0),
    evidence_type   text NOT NULL CHECK (evidence_type IN
                        ('sql_probe', 'metric_api_probe', 'authoritative_doc', 'verified_trajectory')),
    title           text NOT NULL DEFAULT '',
    description     text NOT NULL DEFAULT '',
    source_uri      text,
    probe_query     text,
    observed_sample jsonb,
    verified_at     timestamptz NOT NULL,
    ttl_days        integer NOT NULL DEFAULT 30 CHECK (ttl_days BETWEEN 1 AND 3650),
    verifier        text NOT NULL DEFAULT 'probe_engine',
    acl_tags        text[] NOT NULL DEFAULT '{}',
    valid_period    tstzrange NOT NULL CHECK (NOT isempty(valid_period) AND upper_inc(valid_period) = false),
    created_at      timestamptz NOT NULL,
    expired_at      timestamptz,
    UNIQUE (tenant_id, ontology_ver, evidence_id),
    CHECK (expired_at IS NULL OR expired_at > created_at)
);

-- 5) 检索与遍历索引。
--
-- 读取侧的四棵 btree 不带 `WHERE expired_at IS NULL` 局部条件：知识滞后切片必须能读到
-- "当时已知、事后被取代"的历史行，而带局部条件的索引根本不含这些行，只会逼出顺序扫。
-- 排他约束仍按 expired_at IS NULL 局部化——那条约束管的是"当前不得重复"，与历史读无关。
CREATE INDEX IF NOT EXISTS term_vec_hnsw ON ontology.term USING hnsw (embedding vector_cosine_ops);
CREATE INDEX IF NOT EXISTS term_aliases_gin ON ontology.term USING gin (aliases);
CREATE INDEX IF NOT EXISTS term_search_trgm ON ontology.term
    USING gin (ontology.search_term(name, aliases) gin_trgm_ops);
CREATE INDEX IF NOT EXISTS term_scope_btree ON ontology.term (tenant_id, ontology_ver, business_domain);
CREATE INDEX IF NOT EXISTS term_period_gist ON ontology.term USING gist (valid_period);
CREATE INDEX IF NOT EXISTS relation_source_btree ON ontology.relation (ontology_ver, source_id, relation_type);
CREATE INDEX IF NOT EXISTS relation_target_btree ON ontology.relation (ontology_ver, target_id, relation_type);
CREATE INDEX IF NOT EXISTS relation_period_gist ON ontology.relation USING gist (valid_period);
CREATE INDEX IF NOT EXISTS mapping_term_btree ON ontology.mapping (tenant_id, ontology_ver, term_id, priority);
CREATE INDEX IF NOT EXISTS rule_target_gin ON ontology.constraint_rule USING gin (target_ids);
CREATE INDEX IF NOT EXISTS rule_period_gist ON ontology.constraint_rule USING gist (valid_period);
CREATE INDEX IF NOT EXISTS evidence_target_gin ON ontology.evidence USING gin (target_ids);

-- 6) 行级安全：ENABLE 之后还要 FORCE，否则表所有者（ontology_owner）依旧绕过策略。
ALTER TABLE ontology.concept ENABLE ROW LEVEL SECURITY;
ALTER TABLE ontology.concept FORCE ROW LEVEL SECURITY;
ALTER TABLE ontology.term ENABLE ROW LEVEL SECURITY;
ALTER TABLE ontology.term FORCE ROW LEVEL SECURITY;
ALTER TABLE ontology.relation ENABLE ROW LEVEL SECURITY;
ALTER TABLE ontology.relation FORCE ROW LEVEL SECURITY;
ALTER TABLE ontology.mapping ENABLE ROW LEVEL SECURITY;
ALTER TABLE ontology.mapping FORCE ROW LEVEL SECURITY;
ALTER TABLE ontology.constraint_rule ENABLE ROW LEVEL SECURITY;
ALTER TABLE ontology.constraint_rule FORCE ROW LEVEL SECURITY;
ALTER TABLE ontology.evidence ENABLE ROW LEVEL SECURITY;
ALTER TABLE ontology.evidence FORCE ROW LEVEL SECURITY;

-- 策略一律 fail-closed：会话没有设好 app.ontology_* 时 current_setting 返回 NULL，
-- 比较结果为 NULL，SELECT Policy 不放行，读到的就是空集而不是全表。
-- 业务时间窗（valid_period @> as_of）与系统时间窗（created_at <= known_at）由读取侧
-- 显式带参下发，不放进策略：GUC 里的时刻任何会话都能自行 SET，不是授权边界。
DROP POLICY IF EXISTS concept_scope ON ontology.concept;
CREATE POLICY concept_scope ON ontology.concept FOR SELECT TO PUBLIC USING (
    tenant_id = current_setting('app.ontology_tenant', true)
    AND ontology_ver = current_setting('app.ontology_ver', true)
    AND business_domain = any (string_to_array(current_setting('app.ontology_domains', true), ','))
);

DROP POLICY IF EXISTS term_scope ON ontology.term;
CREATE POLICY term_scope ON ontology.term FOR SELECT TO PUBLIC USING (
    tenant_id = current_setting('app.ontology_tenant', true)
    AND ontology_ver = current_setting('app.ontology_ver', true)
    AND business_domain = any (string_to_array(current_setting('app.ontology_domains', true), ','))
    AND (acl_tags = '{}' OR acl_tags && string_to_array(current_setting('app.ontology_acl_tags', true), ','))
);

DROP POLICY IF EXISTS relation_scope ON ontology.relation;
CREATE POLICY relation_scope ON ontology.relation FOR SELECT TO PUBLIC USING (
    tenant_id = current_setting('app.ontology_tenant', true)
    AND ontology_ver = current_setting('app.ontology_ver', true)
    AND business_domain = any (string_to_array(current_setting('app.ontology_domains', true), ','))
    AND (acl_tags = '{}' OR acl_tags && string_to_array(current_setting('app.ontology_acl_tags', true), ','))
);

DROP POLICY IF EXISTS mapping_scope ON ontology.mapping;
CREATE POLICY mapping_scope ON ontology.mapping FOR SELECT TO PUBLIC USING (
    tenant_id = current_setting('app.ontology_tenant', true)
    AND ontology_ver = current_setting('app.ontology_ver', true)
    AND business_domain = any (string_to_array(current_setting('app.ontology_domains', true), ','))
    AND (acl_tags = '{}' OR acl_tags && string_to_array(current_setting('app.ontology_acl_tags', true), ','))
);

DROP POLICY IF EXISTS rule_scope ON ontology.constraint_rule;
CREATE POLICY rule_scope ON ontology.constraint_rule FOR SELECT TO PUBLIC USING (
    tenant_id = current_setting('app.ontology_tenant', true)
    AND ontology_ver = current_setting('app.ontology_ver', true)
    AND business_domain = any (string_to_array(current_setting('app.ontology_domains', true), ','))
    AND (acl_tags = '{}' OR acl_tags && string_to_array(current_setting('app.ontology_acl_tags', true), ','))
);

DROP POLICY IF EXISTS evidence_scope ON ontology.evidence;
CREATE POLICY evidence_scope ON ontology.evidence FOR SELECT TO PUBLIC USING (
    tenant_id = current_setting('app.ontology_tenant', true)
    AND ontology_ver = current_setting('app.ontology_ver', true)
    AND business_domain = any (string_to_array(current_setting('app.ontology_domains', true), ','))
    AND (acl_tags = '{}' OR acl_tags && string_to_array(current_setting('app.ontology_acl_tags', true), ','))
);

-- 写侧没有策略：PostgreSQL 对 INSERT/UPDATE/DELETE 采取"无放行策略即拒绝"，
-- 因此 demo_ontology 与 ontology_owner 都改不动任何一行，装载只可能来自 BYPASSRLS 的迁移身份。

-- 7) 授权：只给 SELECT，且只给 demo_ontology。PUBLIC 在全库层拿不到 schema 使用权。
REVOKE ALL ON SCHEMA ontology FROM PUBLIC;
GRANT USAGE ON SCHEMA ontology TO demo_ontology;
GRANT SELECT ON ontology.tenant, ontology.domain, ontology.release TO demo_ontology;
GRANT SELECT ON ontology.concept, ontology.term, ontology.relation,
                 ontology.mapping, ontology.constraint_rule, ontology.evidence TO demo_ontology;
-- 表所有者换成 ontology_owner，让"谁读"与"谁拥有"彻底分离。
ALTER TABLE ontology.tenant OWNER TO ontology_owner;
ALTER TABLE ontology.domain OWNER TO ontology_owner;
ALTER TABLE ontology.release OWNER TO ontology_owner;
ALTER TABLE ontology.concept OWNER TO ontology_owner;
ALTER TABLE ontology.term OWNER TO ontology_owner;
ALTER TABLE ontology.relation OWNER TO ontology_owner;
ALTER TABLE ontology.mapping OWNER TO ontology_owner;
ALTER TABLE ontology.constraint_rule OWNER TO ontology_owner;
ALTER TABLE ontology.evidence OWNER TO ontology_owner;  -- 身份序列随表一并转移

-- demo_app（工作台身份）既进不了 ontology schema，也读不到任何本体表；
-- demo_ontology 反过来对 app/snapshot/evaluation 一无所知。双向隔离由 ontology-verify 复验。
REVOKE ALL ON ALL TABLES IN SCHEMA ontology FROM demo_app;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA ontology FROM demo_app;
REVOKE ALL ON SCHEMA ontology FROM demo_app;

INSERT INTO app.schema_migration (version)
VALUES ('0005_iteration3_ontology')
ON CONFLICT (version) DO NOTHING;
