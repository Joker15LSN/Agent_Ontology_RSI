-- 迭代 6 二轮补修 · 实况配对复验的冻结业务投影（T06 二轮阻塞 2）。
--
-- 验收复现：C_evo6_missing_blind 的两侧运行盖着 D_iter5 的章，读却是 app.* 活表——
-- 事后把一份华东已签口径合同 +50 万，两侧配对复验立刻读出 2500.00，报告仍声明
-- D_iter5 且覆盖同 ID。"声明只读快照"必须绑定实际读取路径，而不是封套上的字符串。
--
-- 本迁移建立 ``frozen`` 投影：与业务事实表同构、按 ``data_snapshot`` 维度复制一份，
-- 内容由 ``evolution_center/bootstrap.py`` 在 migrate 引导时物化（每个发布锚点声明过的
-- 快照各冻结一份当前种子态）。evolution-replay 的业务事实读取经 SnapshotBoundStore
-- 钉在声明快照上；快照未冻结时报可理解的失败。API 身份只读，写入只随属主链路重来。

BEGIN;

CREATE SCHEMA IF NOT EXISTS frozen;

-- 列序与源表逐列对齐（bootstrap 以 SELECT %(snapshot)s, s.* 整行复制）。
CREATE TABLE IF NOT EXISTS frozen.demo_contract (
    data_snapshot text NOT NULL,
    contract_id text NOT NULL,
    region text NOT NULL,
    signed_year integer NOT NULL,
    amount_wan numeric (14, 2) NOT NULL,
    caliber text NOT NULL CHECK (caliber IN ('signed', 'draft')),
    owner_name text NOT NULL,
    contact_email text NOT NULL,
    employee_no text NOT NULL,
    PRIMARY KEY (data_snapshot, contract_id)
);

CREATE TABLE IF NOT EXISTS frozen.headcount_fact (
    data_snapshot text NOT NULL,
    fact_id text NOT NULL,
    department text NOT NULL,
    region text NOT NULL,
    period text NOT NULL,
    caliber text NOT NULL CHECK (caliber IN ('active', 'pending_leave')),
    headcount integer NOT NULL CHECK (headcount >= 0),
    PRIMARY KEY (data_snapshot, fact_id)
);

CREATE INDEX IF NOT EXISTS frozen_demo_contract_lookup_idx
    ON frozen.demo_contract (data_snapshot, region, signed_year, caliber);
CREATE INDEX IF NOT EXISTS frozen_headcount_fact_lookup_idx
    ON frozen.headcount_fact (data_snapshot, period, region, department, caliber);

-- 读侧：api（demo_app）跑重读与离线重放共用 store，冻结投影只读；写侧留给属主链路的
-- bootstrap（postgres 属主身份），任何 HTTP/运行身份都无法改写"已声明的过去"。
GRANT USAGE ON SCHEMA frozen TO demo_app, demo_evolution, demo_evaluator;
GRANT SELECT ON ALL TABLES IN SCHEMA frozen TO demo_app, demo_evolution, demo_evaluator;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA frozen
    GRANT SELECT ON TABLES TO demo_app, demo_evolution, demo_evaluator;

COMMIT;
