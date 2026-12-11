---
name: hr_360
description: 人力组织域 360 视图：按组织映射与期间读取在职人数，并给出人均口径的可回溯拆法。
version: skill-v2
domains: [hr_org]
tools: [browse_terms, resolve_semantics, query_headcount, resolve_org_unit]
---

# 员工 360（Demo）

用于回答"某个组织单元在某段期间到底有多少人"以及跨域的人均读数。

## 推进链路

1. `resolve_org_unit` 先把部门对齐到上级区域与下属单元，避免用部门名直接猜区域。
2. `resolve_semantics` 取回「在职人数」的权威映射与 `rule:demo_headcount_active` 约束，
   强制口径是 `active`（在职），含离职的读数只用于内部核对。
3. `query_headcount` 按 `department` + `period` 取数；期间粒度为半年（2026H1 / 2026H2）。
4. 跨域人均＝合同经营域的合同额 ÷ 人力组织域的在职人数，两侧必须来自同一次运行，
   且各自都带出自己的强制口径。

## 隐私边界

员工姓名、工号、邮箱属于受限字段：对外经验与作答只出现聚合值或占位符，
个人级读数留在原始作用域内，不进入公共经验条目。

## 时间性提示

期间切片之间不做同比替代：先确定问题问的是哪一个期间，再取该期间的在册人数。
skill-v2 增量：取数前先复述问题所属期间（如 `2026H1`），答复中的数值必须与所复述期间一致。
