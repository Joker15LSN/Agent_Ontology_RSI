-- 迭代 2 补修：运行行固化滚动批次 + 进化角色改走最小权限投影视图。
-- 与其他迁移一样按文件名排序执行且幂等；旧卷重放本文件即可补齐列与视图。

ALTER TABLE app.evaluation_run ADD COLUMN IF NOT EXISTS window_key text;
CREATE INDEX IF NOT EXISTS evaluation_run_window_idx ON app.evaluation_run (option_id, window_key);

-- 单一可读时钟：注入了 ontology.demo_clock 就用注入值，否则回退数据库当前时间。
-- 冻结判定在视图与探针之间只有这一个入口，避免 CLI 报告与实际路径各说各话。
CREATE OR REPLACE FUNCTION app.demo_clock() RETURNS timestamptz
LANGUAGE sql STABLE AS $$
    SELECT COALESCE(NULLIF(current_setting('ontology.demo_clock', true), '')::timestamptz, now())
$$;

-- 进化侧的 DB 级投影面：只暴露授权读取角色的运行聚合，且冻结窗口内的滚动批次整体不可见。
-- 无 window_key 的滚动运行无法归因到任何批次，因此按 fail-closed 处理：宁可看不见，
-- 也不让进化侧靠"猜一个批次"把它消费掉。旧卷上补修前提交的运行按运行时刻回填归因。
UPDATE app.evaluation_run run
SET window_key = (
    SELECT w.window_key FROM app.eval_freeze_window w
    WHERE w.starts_at <= run.created_at
    ORDER BY w.starts_at DESC LIMIT 1
)
FROM app.evaluation_option option
WHERE option.id = run.option_id
  AND option.set_key = 'rolling'
  AND run.window_key IS NULL;

DROP VIEW IF EXISTS app.evaluation_run_authorized;
CREATE VIEW app.evaluation_run_authorized AS
SELECT run.id, run.option_id, run.created_by, run.status,
       run.progress_completed, run.progress_total,
       run.snapshot_version, run.dataset_version, run.evaluation_version, run.model_version,
       run.seeds, run.window_key, run.summary, run.error, run.created_at
FROM app.evaluation_run run
JOIN app.evaluation_option option ON option.id = run.option_id
WHERE 'evolution' = ANY(option.reader_roles)
  AND NOT (
      option.set_key = 'rolling'
      AND (
          run.window_key IS NULL
          OR EXISTS (
              SELECT 1 FROM app.eval_freeze_window w
              WHERE w.window_key = run.window_key
                AND w.starts_at <= app.demo_clock()
                AND app.demo_clock() < w.ends_at
          )
      )
  );

-- 宽表收回：服务端（视图 + HTTP 授权聚合）是进化侧唯一的授权聚合提供者。
REVOKE SELECT ON app.evaluation_run FROM demo_evolution;
GRANT SELECT ON app.evaluation_run_authorized TO demo_evolution;
GRANT SELECT ON app.evaluation_run_authorized TO demo_app;
