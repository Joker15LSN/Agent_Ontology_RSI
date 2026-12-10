-- 迭代 2 防护补修：把冻结判定与授权边界收拢到可信服务端。
--
-- 0003 的 app.demo_clock() 取会话级 GUC ontology.demo_clock，而 PostgreSQL 允许任何会话自行
-- SET 两段式自定义参数（无需任何特权），所以报告读者自己就能决定冻结判定：0003 授给
-- demo_evolution 的投影视图因此不是一道授权边界，只是一个由读者填写的开关。
-- 本文件把 SQL 侧的授权判定整体撤下——进化身份不再持有任何数据库报告面，冻结判定只在
-- 可信服务端（clock_now）发生——并按同一可信性要求收回页面身份对授权输入的写权限。
-- 与其他迁移一样按文件名排序执行且幂等；旧卷重放本文件即可撤回 0002/0003 遗留的旧授权。

-- 1) 撤下读者可控的 SQL 报告面：投影视图与其会话时钟函数。
DROP VIEW IF EXISTS app.evaluation_run_authorized;
DROP FUNCTION IF EXISTS app.demo_clock();

-- 2) 进化数据库角色对报告的直接读取权全部收回（宽表 + 报告附表）。
--    0002 曾把宽表授给 demo_evolution，只在空卷跑过 0003 的老库仍需在这里撤回，故重放本文件。
REVOKE ALL ON app.evaluation_run FROM demo_evolution;
REVOKE ALL ON app.eval_metric_baseline FROM demo_evolution;

-- 3) 授权输入对页面身份（demo_app）改为只读：冻结窗口、入口目录、登记锚点与八维基线
--    只能由 bootstrap／worker 身份写入。0001 的 ALTER DEFAULT PRIVILEGES 会把 DML 自动带给
--    app 里后续创建的每张表，因此这里必须显式收回，否则 0002 的“只给 SELECT”会被静默覆盖。
REVOKE INSERT, UPDATE, DELETE ON
    app.evaluation_option,
    app.eval_dataset_version,
    app.eval_freeze_window,
    app.eval_metric_baseline
    FROM demo_app;

-- 4) 登记本次与上次补修的版本，使“旧卷是否已撤回旧授权”可被直接查询。
INSERT INTO app.schema_migration (version)
VALUES ('0003_iteration2_anchors'), ('0004_iteration2_report_guard')
ON CONFLICT (version) DO NOTHING;
