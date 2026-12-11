-- 迭代 6 三轮补修 · 冻结投影的登记面（T06 三轮阻塞 1）。
--
-- 验收复现：D_iter5 已按 2450 万冻结后，官方 evolution-bootstrap 重跑（不重灌业务种子）
-- 会把同 ID 的冻结投影整段重写为活表新值（2500 万），随后两侧配对复验与同 ID 报告
-- 一起跟读新值——"冻结"实际是"重导入即重冻结"，声明的只读快照随引导漂移。
--
-- 本迁移建 ``frozen.snapshot_manifest``：bootstrap 为每个（data_snapshot × 投影表）登记
-- 内容指纹与行数。引导自此改为 freeze-once——已登记的快照 ID 常规引导不再改写；
-- 绕过引导直改冻结行会按指纹报 conflict（不自愈，留审计）；只有"登记过但投影行
-- 丢失"允许引导角色受控重冻。要发布新的预期读数，走发布包锚点显式登记新的
-- ``data_snapshot``，由下一次引导首冻。写侧始终只有属主链路（migrate 的 bootstrap），
-- 0014 的 schema 级 SELECT 默认授权自动覆盖本表，任何运行/HTTP 身份只读。

BEGIN;

CREATE TABLE IF NOT EXISTS frozen.snapshot_manifest (
    data_snapshot text NOT NULL,
    table_name text NOT NULL,
    row_count integer NOT NULL CHECK (row_count >= 0),
    content_digest text NOT NULL,
    frozen_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (data_snapshot, table_name)
);

COMMIT;
