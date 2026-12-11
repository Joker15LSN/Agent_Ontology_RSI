/**
 * 语义事件到可读运行叙述的唯一接口（迭代 5）。
 *
 * `readRunNarrative(events)` 是全部接口：流式会话与重新打开的持久轨迹都把同一份
 * `{name, payload}` 数组交给它，页面只渲染它返回的叙述，因此两条路径的呈现一致。
 *
 * 读取口径
 * - 只读服务端载荷里真实存在的字段：缺失的字段按 `null`／空列表处理，不推断、不补齐；
 *   载荷形状不符时该条目降级为空，原始载荷仍由事件时间线逐条展示。
 * - 计划事件的 `nodes`、`edges`、`revision` 既可能出现在载荷顶层，也可能收在 `plan_dag` 里，两处都读。
 *   `edges` 缺失时按同一份 `depends_on` 画出依赖边，只用于渲染，可读文本始终以 `depends_on` 为准。
 * - 口径结论只由事件给出：`evaluation.rule_violation` 决定阻断与自动纠正，
 *   `ontology.rule_applied` 的 `applied` 决定强制口径是否被执行；没有任何核验事件时为 `unchecked`。
 */

import type { SemanticEvent } from './api';
import { isRecord, type JsonRecord } from './http';

export type Row = { label: string; value: string };

export type PlanNode = { id: string; label: string; state: string | null; dependsOn: string[] };

export type PlanEdge = { from: string; to: string };

export type PlanRevision = {
  key: string;
  kind: 'created' | 'revised';
  planId: string | null;
  revision: number | null;
  reason: string | null;
  nodes: PlanNode[];
  edges: PlanEdge[];
};

export type TeamSpawn = {
  key: string;
  teamId: string | null;
  roles: string[];
  domains: string[];
  members: { name: string | null; role: string | null }[];
  permissionInherited: boolean | null;
  policyRuleId: string | null;
};

export type ToolRetry = {
  key: string;
  tool: string | null;
  errorType: string | null;
  attempt: number | null;
  maxAttempts: number | null;
  paramDiff: Row[];
  reason: string | null;
  recovered: boolean | null;
};

export type RuleApplied = {
  key: string;
  constraintId: string | null;
  applied: boolean | null;
  detail: string | null;
};

export type RuleViolation = {
  key: string;
  checkId: string | null;
  constraintId: string | null;
  tool: string | null;
  detail: string | null;
  severity: string | null;
  autoRepaired: boolean | null;
};

export type RunVerdict = 'clean' | 'corrected' | 'blocked' | 'unchecked';

export type RunNarrative = {
  plans: PlanRevision[];
  team: TeamSpawn[];
  retries: ToolRetry[];
  ruleApplied: RuleApplied[];
  violations: RuleViolation[];
  verdict: RunVerdict;
};

function text(source: JsonRecord, key: string): string | null {
  const value = source[key];
  return typeof value === 'string' ? value : null;
}

function flag(source: JsonRecord, key: string): boolean | null {
  const value = source[key];
  return typeof value === 'boolean' ? value : null;
}

function count(source: JsonRecord, key: string): number | null {
  const value = source[key];
  return typeof value === 'number' && Number.isFinite(value) ? value : null;
}

function strings(source: JsonRecord, key: string): string[] {
  const value = source[key];
  return Array.isArray(value) ? value.filter((item): item is string => typeof item === 'string') : [];
}

function records(source: JsonRecord, key: string): JsonRecord[] {
  const value = source[key];
  return Array.isArray(value) ? value.filter(isRecord) : [];
}

function formatValue(value: unknown): string {
  if (value === null || value === undefined) return '—';
  if (typeof value === 'string') return value;
  if (typeof value === 'number' || typeof value === 'boolean') return String(value);
  try {
    return JSON.stringify(value) ?? '—';
  } catch {
    return String(value);
  }
}

function rows(value: unknown): Row[] {
  return isRecord(value)
    ? Object.entries(value).map(([key, item]) => ({ label: key, value: formatValue(item) }))
    : [];
}

function readPlanNode(source: JsonRecord): PlanNode | null {
  const id = text(source, 'id');
  if (id === null) return null;
  return {
    id,
    label: text(source, 'subject') ?? id,
    state: text(source, 'state'),
    dependsOn: strings(source, 'depends_on'),
  };
}

function readPlanEdges(dag: JsonRecord, nodes: PlanNode[]): PlanEdge[] {
  const declared = records(dag, 'edges')
    .map((edge) => ({ from: text(edge, 'from'), to: text(edge, 'to') }))
    .filter((edge): edge is PlanEdge => edge.from !== null && edge.to !== null);
  if (declared.length > 0) return declared;
  const known = new Set(nodes.map((node) => node.id));
  return nodes.flatMap((node) =>
    node.dependsOn.filter((dependency) => known.has(dependency)).map((dependency) => ({ from: dependency, to: node.id })),
  );
}

function readPlan(event: SemanticEvent, index: number): PlanRevision {
  const payload = event.payload;
  const dag = isRecord(payload.plan_dag) ? payload.plan_dag : payload;
  const nodes = records(dag, 'nodes')
    .map(readPlanNode)
    .filter((node): node is PlanNode => node !== null);
  return {
    key: `${event.name}-${index}`,
    kind: event.name === 'agent.plan_revised' ? 'revised' : 'created',
    planId: text(payload, 'plan_id'),
    revision: count(payload, 'revision'),
    reason: text(payload, 'revision_reason') ?? text(payload, 'reason'),
    nodes,
    edges: readPlanEdges(dag, nodes),
  };
}

function readTeam(event: SemanticEvent, index: number): TeamSpawn {
  const payload = event.payload;
  return {
    key: `${event.name}-${index}`,
    teamId: text(payload, 'team_id'),
    roles: strings(payload, 'spawned_roles'),
    domains: strings(payload, 'domains_covered'),
    members: records(payload, 'members').map((member) => ({
      name: text(member, 'name') ?? text(member, 'agent_name'),
      role: text(member, 'role'),
    })),
    permissionInherited: flag(payload, 'permission_inherited'),
    policyRuleId: text(payload, 'policy_rule_id'),
  };
}

function readRetry(event: SemanticEvent, index: number): ToolRetry {
  const payload = event.payload;
  return {
    key: `${event.name}-${index}`,
    tool: text(payload, 'tool_name') ?? text(payload, 'tool'),
    errorType: text(payload, 'error_type'),
    attempt: count(payload, 'attempt_num') ?? count(payload, 'attempt'),
    maxAttempts: count(payload, 'max_attempts'),
    paramDiff: rows(payload.param_diff),
    reason: text(payload, 'reason'),
    recovered: flag(payload, 'recovered'),
  };
}

function readRuleApplied(event: SemanticEvent, index: number): RuleApplied {
  const payload = event.payload;
  return {
    key: `${event.name}-${index}`,
    constraintId: text(payload, 'constraint_id'),
    applied: flag(payload, 'applied'),
    detail: text(payload, 'violation_detail') ?? text(payload, 'detail'),
  };
}

function readViolation(event: SemanticEvent, index: number): RuleViolation {
  const payload = event.payload;
  return {
    key: `${event.name}-${index}`,
    checkId: text(payload, 'check_id'),
    constraintId: text(payload, 'constraint_id'),
    tool: text(payload, 'tool') ?? text(payload, 'tool_name'),
    detail: text(payload, 'detail') ?? text(payload, 'violation_detail'),
    severity: text(payload, 'severity'),
    autoRepaired: flag(payload, 'auto_repaired') ?? flag(payload, 'recovered'),
  };
}

function verdictOf(violations: RuleViolation[], ruleApplied: RuleApplied[]): RunVerdict {
  if (violations.length > 0) {
    // 未明确标注自动纠正的违规一律按阻断处理，页面不替服务端判定已修复。
    return violations.every((violation) => violation.autoRepaired === true) ? 'corrected' : 'blocked';
  }
  if (ruleApplied.some((entry) => entry.applied === false)) return 'blocked';
  return ruleApplied.length > 0 ? 'clean' : 'unchecked';
}

export function readRunNarrative(events: SemanticEvent[]): RunNarrative {
  const plans: PlanRevision[] = [];
  const team: TeamSpawn[] = [];
  const retries: ToolRetry[] = [];
  const ruleApplied: RuleApplied[] = [];
  const violations: RuleViolation[] = [];

  events.forEach((event, index) => {
    switch (event.name) {
      case 'agent.plan_created':
      case 'agent.plan_revised':
        plans.push(readPlan(event, index));
        break;
      case 'agent.team_spawned':
        team.push(readTeam(event, index));
        break;
      case 'agent.tool_retry':
        retries.push(readRetry(event, index));
        break;
      case 'ontology.rule_applied':
        ruleApplied.push(readRuleApplied(event, index));
        break;
      case 'evaluation.rule_violation':
        violations.push(readViolation(event, index));
        break;
      default:
        break;
    }
  });

  return { plans, team, retries, ruleApplied, violations, verdict: verdictOf(violations, ruleApplied) };
}

/** 拓扑分层：同一层的节点互不依赖，可并行执行；成环的残余节点落在最后一层。 */
export function planWaves(nodes: PlanNode[]): string[][] {
  const known = new Set(nodes.map((node) => node.id));
  const remaining = nodes.filter((node) => known.has(node.id));
  const placed = new Set<string>();
  const waves: string[][] = [];
  while (remaining.length > 0) {
    const wave = remaining.filter((node) =>
      node.dependsOn.every((dependency) => !known.has(dependency) || placed.has(dependency)),
    );
    const layer = (wave.length > 0 ? wave : remaining).map((node) => node.id);
    waves.push(layer);
    layer.forEach((id) => placed.add(id));
    for (let index = remaining.length - 1; index >= 0; index -= 1) {
      if (placed.has(remaining[index].id)) remaining.splice(index, 1);
    }
  }
  return waves;
}
