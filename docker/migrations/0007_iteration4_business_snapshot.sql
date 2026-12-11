-- 迭代 4 / D04 第三次补修：治理 L4 专用的版本化只读业务投影。
-- 报告声明快照 D_iter2_20261211，业务读数就必须来自按 ID + 内容可追溯的固定投影，
-- 而不是随时可能被普通订单写入改动的在线 app.demo_contract。数据由
-- governance-bootstrap 从版本化种子 demo-v1 确定性物化（见 governance/snapshot.py），
-- 治理身份 demo_governance 仅获得这三张表的 SELECT。

CREATE TABLE IF NOT EXISTS governance.business_snapshot (
    snapshot_id       text PRIMARY KEY,
    generator_version text NOT NULL,
    seed              integer NOT NULL,
    content_sha256    text NOT NULL,
    source_version    text NOT NULL,
    built_at          timestamptz NOT NULL DEFAULT now(),
    note              text
);

CREATE TABLE IF NOT EXISTS governance.snap_contract (
    snapshot_id  text NOT NULL REFERENCES governance.business_snapshot(snapshot_id) ON DELETE CASCADE,
    contract_id  text NOT NULL,
    region       text NOT NULL,
    signed_year  integer NOT NULL,
    amount_wan   numeric(14, 2) NOT NULL,
    caliber      text NOT NULL,
    PRIMARY KEY (snapshot_id, contract_id)
);

CREATE TABLE IF NOT EXISTS governance.snap_constraint (
    snapshot_id       text NOT NULL REFERENCES governance.business_snapshot(snapshot_id) ON DELETE CASCADE,
    constraint_id     text NOT NULL,
    severity          text NOT NULL,
    mandatory_caliber text,
    rule              text NOT NULL,
    PRIMARY KEY (snapshot_id, constraint_id)
);

CREATE INDEX IF NOT EXISTS snap_contract_lookup_idx
    ON governance.snap_contract (snapshot_id, region, signed_year, caliber);

REVOKE ALL ON SCHEMA governance FROM PUBLIC;
GRANT USAGE ON SCHEMA governance TO demo_governance;
REVOKE ALL ON governance.business_snapshot, governance.snap_contract, governance.snap_constraint FROM PUBLIC;
GRANT SELECT ON governance.business_snapshot, governance.snap_contract, governance.snap_constraint TO demo_governance;
-- 页面/在线只读身份拿不到业务投影（治理专用，盲测隔离边界不变）。
REVOKE ALL ON governance.business_snapshot, governance.snap_contract, governance.snap_constraint
    FROM demo_app, demo_ontology;
