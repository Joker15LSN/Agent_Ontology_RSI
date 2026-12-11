-- 迭代 7 · 双层归因与配对反事实评测：counterfactual 运行账本。
--
-- 这本质上是**离线评测事实**，不是页面可写状态：
-- 1) 写侧只有 ``demo_evolution``（compose 里只有一次性 counterfactual-runner / bootstrap 进程
--    拿到 ONTOLOGY_EVOLUTION_DATABASE_URL），在线 api 身份 demo_release 对本 schema 只有 SELECT，
--    因此页面侧既改不动已完成的报告，也无法把门控结果"代填"进账本；
-- 2) 案例素材不落库——运行行只登记 ``case_id`` 与判分结果。库里存一份可能漂移的题集，
--    等于给盲测标准答案开第二个写入口（版本化种子 :file:`docker/seed/counterfactual-v1.json`
--    是唯一素材源，装载即自检）；
-- 3) ``idempotency_key`` 上的唯一约束是 409 的存储层兜底：受理侧重试同一把键只会读到同一行。

BEGIN;

CREATE SCHEMA IF NOT EXISTS counterfactual;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'counterfactual_owner') THEN
        CREATE ROLE counterfactual_owner NOLOGIN;
    END IF;
END
$$;

-- 运行行：状态机 queued → running → completed/failed/blocked（应用层校验迁移，
-- 存储层校验取值），document 存投影后的矩阵/诊断/干预/门控结果。
CREATE TABLE IF NOT EXISTS counterfactual.run (
    run_id text PRIMARY KEY,
    case_id text NOT NULL,
    status text NOT NULL CHECK (status IN ('queued', 'running', 'completed', 'failed', 'blocked')),
    idempotency_key text NOT NULL UNIQUE,
    subject text NOT NULL DEFAULT '',
    document jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    -- 失联回收依据：runner 每格落一次心跳，超时行由 abandon_stale 落到 failed，
    -- 不会永远占着队列（持久化调度与重试预算属迭代 8）。
    heartbeat_at timestamptz
);

CREATE INDEX IF NOT EXISTS counterfactual_run_queue_idx ON counterfactual.run (status, created_at);
CREATE INDEX IF NOT EXISTS counterfactual_run_case_idx ON counterfactual.run (case_id, created_at DESC);

-- 四格报告：按 (案例, 格) 定 ID，因此**重跑同一案例会改写同一行**（归属一并迁移到最新运行）。
-- 这不是缺陷而是判据：联合证据绑定 report_id + 内容摘要，读取侧复核（verify_joint_evidence）
-- 看到同 ID 内容变化即报"报告被改写"，旧运行则读到"报告缺失"——两条路都拒绝沿用旧门控结论。
CREATE TABLE IF NOT EXISTS counterfactual.cell_report (
    report_id text PRIMARY KEY,
    run_id text NOT NULL REFERENCES counterfactual.run (run_id) ON DELETE CASCADE,
    cell text NOT NULL CHECK (cell IN ('A', 'B', 'C', 'D')),
    document jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS counterfactual_cell_report_run_idx ON counterfactual.cell_report (run_id, cell);

DO $$
DECLARE
    t record;
BEGIN
    FOR t IN SELECT tablename FROM pg_tables WHERE schemaname = 'counterfactual' LOOP
        EXECUTE format('ALTER TABLE counterfactual.%I OWNER TO counterfactual_owner', t.tablename);
    END LOOP;
END
$$;
ALTER SCHEMA counterfactual OWNER TO counterfactual_owner;
GRANT USAGE ON SCHEMA counterfactual TO counterfactual_owner, demo_evolution, demo_release, demo_app;

-- 离线写侧：唯一持有 DML 的身份（runner / bootstrap 一次性进程）。
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA counterfactual TO demo_evolution;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA counterfactual
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO demo_evolution;

-- 在线读侧：版本中心 / API 身份只能 SELECT——报告可读，结论不可代填。
GRANT SELECT ON ALL TABLES IN SCHEMA counterfactual TO demo_release, demo_app;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA counterfactual
    GRANT SELECT ON TABLES TO demo_release, demo_app;

-- 页面侧受控入口（仅受理）：demo_release 可向 counterfactual.run **追加**一条 queued 运行行，
-- 字段全由服务端生成（run_id/case_id/idempotency_key/subject/created_at）。这里刻意不给
-- UPDATE 与 DELETE：受理之后谁能把 queued 改成 completed、谁能抹掉一条运行事实，只有离线身份
-- demo_evolution 做得到。cell_report 不在本授权内——报告行是评测结果，写面仍只在离线链。
-- 因此"页面只提交 case_id"与"评测结果与统计仍为离线写"这两条边界在数据库层同时成立。
GRANT INSERT ON counterfactual.run TO demo_release;

COMMIT;
