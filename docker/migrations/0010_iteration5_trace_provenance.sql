-- 迭代 5 补修：轨迹自带的来源边界。
--
-- 0001 建的 app.trajectory 只记题目与版本锚点，没有写入者的租户/部门/可见性，因此
-- 「这条轨迹谁能回放」过去只能靠题目常量猜：另一租户被拒的运行也会被并入本租户的公共经验。
-- 这里补齐服务端判读要用的六列，全部带默认值，历史行按 public 落位——D01~D04 的公开轨迹、
-- SSE 帧与 /api/traces 旧入口的行为不变，只有补修后新写入的运行才带真实边界。
-- 与 0001~0009 一样按文件名排序执行且幂等，旧卷重放即可补齐。

ALTER TABLE app.trajectory ADD COLUMN IF NOT EXISTS tenant text NOT NULL DEFAULT '';
ALTER TABLE app.trajectory ADD COLUMN IF NOT EXISTS owner_subject text NOT NULL DEFAULT '';
ALTER TABLE app.trajectory ADD COLUMN IF NOT EXISTS owner_role text NOT NULL DEFAULT '';
ALTER TABLE app.trajectory ADD COLUMN IF NOT EXISTS owner_department text NOT NULL DEFAULT '';
ALTER TABLE app.trajectory ADD COLUMN IF NOT EXISTS visibility text
    NOT NULL DEFAULT 'public' CHECK (visibility IN ('public', 'department', 'personal'));
ALTER TABLE app.trajectory ADD COLUMN IF NOT EXISTS effective_domains jsonb
    NOT NULL DEFAULT '[]'::jsonb;

-- 历史行没有可考的写入者，按公开处理而不是按最严处理：把它们一律降级会让既有公开轨迹读不到。
UPDATE app.trajectory SET visibility = 'public' WHERE visibility IS NULL OR visibility = '';

-- 经验漏斗按「租户 + 可见性」筛输入，避免为一次构建全表扫描。
CREATE INDEX IF NOT EXISTS trajectory_provenance_idx
    ON app.trajectory (tenant, visibility, created_at DESC);
