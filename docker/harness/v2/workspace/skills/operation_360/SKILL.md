---
name: operation_360
description: 合同经营域 360 视图：把区域、年度与强制签约口径串成一条可回溯的经营读数链路。
version: skill-v2
domains: [contract_ops]
tools: [browse_terms, resolve_semantics, query_contract_metric]
---

# 运营 360（Demo）

用于回答"某区域某年度到底签了多少"这一类经营读数问题。

## 推进链路

1. `browse_terms` 命中「合同额 / 签约额」概念，确认问题指向被治理指标。
2. `resolve_semantics` 取回权威映射与 `rule:demo_signed_contracts` 约束，记下强制口径 `signed`。
3. `query_contract_metric` 只按强制口径取数；若返回口径违规，改用带出的修正值。
4. 年度对比（如 2025 vs 2026）分两次取数，不要混用不同年度的合同集合。

## 输出要求

- 数值、单位（万元）、合同份数与口径同时出现。
- 结论要能回溯到本次运行的工具结果，禁止把草稿口径当作对外数值。

## 时间性提示

合同额按签约年度归集，跨年度对比时口径必须一致；同一年度内的期间切片由组织映射决定，
不要用期间合计替代年度总额。
