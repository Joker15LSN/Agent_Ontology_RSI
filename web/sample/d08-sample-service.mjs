#!/usr/bin/env node
/**
 * D08 前端临时样例服务。
 *
 * 真实 D08 后端尚未集成进本工作树，本服务只按共享任务单的 `/api/scheduler/*` 契约提供七个入口，
 * 供前端在浏览器里复验预算与触发概览、任务队列与详情、授权触发、双 Owner 签批、版本历史与授权回滚；
 * 它不是交付运行面的一部分，正式验收以真实集成候选为准。数据全部是合成样例：四域题库、经营＋员工投入产出、
 * 事件与审批身份都是演示资产，不含真实盲测题干、标签或答案。其余 `/api/*` 原样转发到本机 Compose 工作台，
 * 其余路径提供 `web/dist` 静态资源，因此同源约束与真实部署一致。
 *
 * 响应与共享契约逐字段对齐：概览给 `clock_now`／`budget`／`triggers`／`eval_assets`／`age_evaluation`／`permissions`；
 * 任务摘要给契约规定的十四个字段；详情追加 `steps`（七角色）／`approvals`／`canary`／`l4_dag`／
 * `cross_domain_alignment`／`failures`／`notes`，未生成的结构一律给 `null`。
 *
 * 样例凭据（仅本服务识别，不是 Demo 正式凭据）：
 * - `sample-operator`：可读全部任务与版本，可触发、可回滚，可签批经营 360 与员工 360。
 * - `sample-viewer`：只读，触发／签批／回滚写请求 403。
 * - `sample-outsider`：对整个调度入口 403。
 * - `sample-tenant-b`：另一租户身份，对整个调度入口 403（跨租户）。
 * 无凭据或未知凭据一律 401。
 *
 * 状态码：401 身份缺失/无效、403 权限不足或幂等键属于另一身份、404 未知或不可见、
 * 409 陈旧修订号或幂等键换体、422 输入无效（缺或过短的 Idempotency-Key、非法 JSON、多余字段、未知取值）。
 *
 * 样例专用控制入口（不属于契约，只用于在浏览器里复现冲突与重试）：
 * - `POST /__sample/stale`：把所有任务与版本的修订号加一，模拟其他操作者先行改动 → 提交即 409。
 * - `POST /__sample/fail-next-write`：让下一次写请求返回一次 503，同一幂等键重放时正常执行。
 *
 * 运行：`node web/sample/d08-sample-service.mjs`（默认 SAMPLE_PORT=22174，SAMPLE_UPSTREAM=http://127.0.0.1:22173）。
 */

import { createServer, request as httpRequest } from 'node:http';
import { readFile } from 'node:fs/promises';
import { extname, join, normalize, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';

const PORT = Number(process.env.SAMPLE_PORT ?? 22174);
const UPSTREAM = process.env.SAMPLE_UPSTREAM ?? 'http://127.0.0.1:22173';
const DIST = resolve(process.env.SAMPLE_DIST ?? fileURLToPath(new URL('../dist', import.meta.url)));
const IDEMPOTENCY_MIN = 4;
const QUEUED_MS = 2000;
const RUNNING_MS = 5000;
const CLOCK_NOW = '2026-12-12T09:00:00+00:00';

const TOKENS = new Map([
  [
    'sample-operator',
    {
      subject: 'demo-scheduler-operator',
      canRead: true,
      canTrigger: true,
      canRollback: true,
      approvableDomains: ['operation_360', 'hr_360'],
    },
  ],
  [
    'sample-viewer',
    {
      subject: 'demo-scheduler-viewer',
      canRead: true,
      canTrigger: false,
      canRollback: false,
      approvableDomains: [],
    },
  ],
  [
    'sample-outsider',
    { subject: 'demo-scheduler-outsider', canRead: false, canTrigger: false, canRollback: false, approvableDomains: [] },
  ],
  [
    'sample-tenant-b',
    { subject: 'demo-scheduler-tenant-b', canRead: false, canTrigger: false, canRollback: false, approvableDomains: [] },
  ],
]);

const DOMAINS = [
  { id: 'operation_360', label: '经营 360' },
  { id: 'hr_360', label: '员工 360' },
  { id: 'marketing_360', label: '营销 360' },
  { id: 'asset_360', label: '资产 360' },
];

const BUDGET = {
  monthly_token_limit: 2_000_000,
  tokens_used: 1_680_000,
  usage_ratio: 0.84,
  warning_threshold: 0.8,
  warning_active: true,
  paused_regular: false,
  max_rounds: 8,
};

const TRIGGERS = {
  trajectory_threshold: 30,
  trajectories_since_checkpoint: 24,
  days_threshold: 7,
  days_since_checkpoint: 5,
  accuracy_drop_threshold_pp: 5,
};

const AGE_EVALUATION = {
  evaluated: true,
  threshold_hops: 3,
  max_observed_hops: 4,
  recommendation: '启用 Apache AGE 图插件承载多跳分析',
  rationale: '实测最大 4 跳超过 3 跳负载阈值，递归 CTE 计划在同规模下延迟上升。',
};

const ROLES = [
  { role: 'observer', input: '冻结快照内的脱敏 Episode 批', output: 'IssueClusterList（Top-5 失败与低效簇）' },
  {
    role: 'diagnosis',
    input: 'IssueCluster + 轨迹下钻 + Oracle 干预',
    output: 'RootCauseAttribution（本体 vs Harness 概率与证据链）',
  },
  {
    role: 'ontology_evolver',
    input: '归因报告 + 当前本体 + 只读探针',
    output: 'OntologyPatchDSL（含 evidence_refs 与预测契约）',
  },
  {
    role: 'harness_evolver',
    input: '归因报告 + 参考轨迹 Diff + Pareto 池',
    output: 'HarnessDeltaPatch（含可证伪预测契约）',
  },
  {
    role: 'evaluation',
    input: '候选 (O1,H1) + 五大隔离评测集 + 快照',
    output: 'CounterfactualEvalReport（Δ_O／Δ_H／Δ_OH 与 95% CI）',
  },
  {
    role: 'critic',
    input: 'Patch Diff + 评测报告 + 异常案例',
    output: 'AuditVerdict（过拟合／捷径学习／负向交互／权限风险）',
  },
  {
    role: 'release_controller',
    input: 'EvalReport + AuditVerdict + 审批状态',
    output: 'ACCEPT_PENDING_APPROVAL / ACCEPT_AUTO_PUBLISH / REJECT / ROLLBACK',
  },
];

const L4_DAG = {
  operators: ['OntologyPreFetch', 'ParallelMetricQuery', 'DynamicTeamSpawn', 'CrossDomainCaliberVerify'],
  nodes: [
    { id: 'n1', operator: 'OntologyPreFetch', depends_on: [] },
    { id: 'n2', operator: 'ParallelMetricQuery', depends_on: ['n1'] },
    { id: 'n3', operator: 'ParallelMetricQuery', depends_on: ['n1'] },
    { id: 'n4', operator: 'DynamicTeamSpawn', depends_on: ['n2', 'n3'] },
    { id: 'n5', operator: 'CrossDomainCaliberVerify', depends_on: ['n4'] },
  ],
  validated: true,
};

const ALIGNMENT = {
  domains: [
    { id: 'operation_360', label: '经营 360' },
    { id: 'hr_360', label: '员工 360' },
  ],
  time_grain: '2026-01..2026-11 月度同期',
  org_scope_aligned: true,
  regions: [
    { id: 'east', label: '华东' },
    { id: 'south', label: '华南' },
    { id: 'north', label: '华北' },
  ],
};

const OWNER_ROLE = {
  operation_360: 'operation_360_data_owner',
  hr_360: 'hr_360_data_owner',
  marketing_360: 'marketing_360_data_owner',
  asset_360: 'asset_360_data_owner',
};

function approvalRow(domain, status = 'pending') {
  return {
    domain,
    required_role: OWNER_ROLE[domain] ?? `${domain}_data_owner`,
    status,
    actor: status === 'pending' ? null : 'demo-scheduler-operator',
    reason: status === 'pending' ? null : '样例签批：影响面与探针证据已复核。',
    decided_at: status === 'pending' ? null : CLOCK_NOW,
  };
}

const JOBS = new Map();
let jobSequence = 0;

function seedJob(job) {
  JOBS.set(job.id, { settled: true, createdAtMs: 0, ...job });
}

seedJob({
  id: 'job-sample-cross-domain',
  kind: 'cross_domain_roi_demo',
  priority: 'high',
  status: 'awaiting_approval',
  trigger_reason: '经营＋员工跨域投入产出演示：区域-组织映射缺口与口径未对齐',
  idempotency_key: 'sample-seed-cross-domain',
  round_count: 3,
  max_rounds: 8,
  tokens_spent: 412_000,
  snapshot_version: 'D_iter8_demo',
  release_bundle_id: 'R_demo_004',
  revision: 4,
  created_at: '2026-12-12T08:10:00+00:00',
  updated_at: '2026-12-12T08:42:00+00:00',
  approvals: [approvalRow('operation_360', 'approved'), approvalRow('hr_360', 'pending')],
  canary: null,
  l4_dag: L4_DAG,
  cross_domain_alignment: ALIGNMENT,
  failures: [],
  notes: ['等待经营 360 与员工 360 双 Owner 签批；签批齐备后进入 10% 灰度与模拟 24 小时观察。'],
});

seedJob({
  id: 'job-sample-canary',
  kind: 'regular_batch',
  priority: 'normal',
  status: 'canary_observing',
  trigger_reason: '常规批次：累计有效轨迹达到 30 条',
  idempotency_key: 'sample-seed-regular',
  round_count: 2,
  max_rounds: 8,
  tokens_spent: 268_000,
  snapshot_version: 'D_iter8_demo',
  release_bundle_id: 'R_demo_004',
  revision: 6,
  created_at: '2026-12-11T22:00:00+00:00',
  updated_at: '2026-12-12T03:00:00+00:00',
  approvals: [],
  canary: {
    release_id: 'R_demo_004',
    weight_percent: 10,
    started_at: '2026-12-12T03:00:00+00:00',
    observe_hours_required: 24,
    observe_hours_elapsed: 6,
    ready_to_promote: false,
  },
  l4_dag: L4_DAG,
  cross_domain_alignment: null,
  failures: [],
  notes: ['10% 灰度观测中：模拟时钟尚未走满 24 小时，服务端判定尚不可全量。'],
});

seedJob({
  id: 'job-sample-completed',
  kind: 'high_priority_event',
  priority: 'high',
  status: 'completed',
  trigger_reason: '高优事件：核心指标口径发布',
  idempotency_key: 'sample-seed-metric-release',
  round_count: 1,
  max_rounds: 8,
  tokens_spent: 96_000,
  snapshot_version: 'D_iter8_demo',
  release_bundle_id: 'R_demo_003',
  revision: 9,
  created_at: '2026-12-10T09:00:00+00:00',
  updated_at: '2026-12-10T09:40:00+00:00',
  approvals: [],
  canary: null,
  l4_dag: null,
  cross_domain_alignment: null,
  failures: [],
  notes: ['纯 L1 经验进化：门控判定 ACCEPT_AUTO_PUBLISH，已随主流量发布。'],
});

seedJob({
  id: 'job-sample-paused',
  kind: 'regular_batch',
  priority: 'normal',
  status: 'paused_budget',
  trigger_reason: '常规批次：距上次 Checkpoint 满 7 天',
  idempotency_key: 'sample-seed-paused',
  round_count: 8,
  max_rounds: 8,
  tokens_spent: 604_000,
  snapshot_version: 'D_iter8_demo',
  release_bundle_id: null,
  revision: 2,
  created_at: '2026-12-09T09:00:00+00:00',
  updated_at: '2026-12-09T11:30:00+00:00',
  approvals: [],
  canary: null,
  l4_dag: null,
  cross_domain_alignment: null,
  failures: [],
  notes: ['月度离线 Token 预算达 100%：常规批次强制暂停，仅保留紧急安全与 Schema 兼容性校验。'],
});

seedJob({
  id: 'job-sample-failed',
  kind: 'high_priority_event',
  priority: 'high',
  status: 'failed',
  trigger_reason: '高优事件：单业务域日准确率骤降 > 5 pp',
  idempotency_key: 'sample-seed-accuracy-drop',
  round_count: 4,
  max_rounds: 8,
  tokens_spent: 300_000,
  snapshot_version: 'D_iter8_demo',
  release_bundle_id: null,
  revision: 5,
  created_at: '2026-12-08T09:00:00+00:00',
  updated_at: '2026-12-08T10:15:00+00:00',
  approvals: [],
  canary: null,
  l4_dag: null,
  cross_domain_alignment: null,
  failures: [
    {
      id: 'prediction_contract_miss',
      detail: '预测契约未达标：目标增益 +15.0 pp，滚动集实测 +4.2 pp，候选被确定性门控拒绝。',
    },
  ],
  notes: ['8 轮预算内未产生可发布候选，保留 Pareto 归档待下一周期。'],
});

const VERSIONS = new Map([
  [
    'R_demo_003',
    {
      release_id: 'R_demo_003',
      ontology_version: 'O_12',
      harness_version: 'H_21',
      model_version: 'M_1',
      status: 'active',
      weight_percent: 90,
      revision: 7,
      domains: [
        { id: 'operation_360', label: '经营 360' },
        { id: 'hr_360', label: '员工 360' },
        { id: 'marketing_360', label: '营销 360' },
        { id: 'asset_360', label: '资产 360' },
      ],
      can_rollback: true,
      updated_at: '2026-12-10T09:40:00+00:00',
    },
  ],
  [
    'R_demo_004',
    {
      release_id: 'R_demo_004',
      ontology_version: 'O_13',
      harness_version: 'H_22',
      model_version: 'M_1',
      status: 'canary',
      weight_percent: 10,
      revision: 3,
      domains: [
        { id: 'operation_360', label: '经营 360' },
        { id: 'hr_360', label: '员工 360' },
      ],
      can_rollback: true,
      updated_at: '2026-12-12T03:00:00+00:00',
    },
  ],
  [
    'R_demo_002',
    {
      release_id: 'R_demo_002',
      ontology_version: 'O_11',
      harness_version: 'H_20',
      model_version: 'M_1',
      status: 'retired',
      weight_percent: 0,
      revision: 5,
      domains: [
        { id: 'operation_360', label: '经营 360' },
        { id: 'hr_360', label: '员工 360' },
      ],
      can_rollback: false,
      updated_at: '2026-12-01T09:00:00+00:00',
    },
  ],
]);

let activeReleaseId = 'R_demo_003';
let previousStableId = 'R_demo_002';
const IDEMPOTENCY = new Map();
let auditSequence = 0;
let failNextWrite = false;

const CONTENT_TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.json': 'application/json; charset=utf-8',
  '.png': 'image/png',
  '.ico': 'image/x-icon',
};

const TRIGGER_KINDS = new Set(['regular_batch', 'high_priority_event', 'cross_domain_roi_demo']);
const EVENT_TYPES = new Set(['ddl_change', 'metric_release', 'accuracy_drop']);
const TRIGGER_BODY_KEYS = new Set(['kind', 'event_type', 'domain', 'accuracy_drop_pp']);
const APPROVE_BODY_KEYS = new Set(['domain', 'decision', 'reason', 'expected_revision']);
const ROLLBACK_BODY_KEYS = new Set(['target_release_id', 'reason', 'expected_revision']);

function send(res, status, payload) {
  const body = JSON.stringify(payload);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(body),
    'Cache-Control': 'no-store',
  });
  res.end(body);
}

function identityOf(req) {
  const header = req.headers.authorization;
  if (typeof header !== 'string' || !header.startsWith('Bearer ')) return null;
  return TOKENS.get(header.slice('Bearer '.length).trim()) ?? null;
}

function statusOf(job) {
  if (job.settled) return job.status;
  const elapsed = Date.now() - job.createdAtMs;
  if (elapsed < QUEUED_MS) return 'queued';
  if (elapsed < RUNNING_MS) return 'running';
  job.settled = true;
  job.status = job.target;
  job.updated_at = CLOCK_NOW;
  return job.status;
}

function summaryOf(job) {
  return {
    id: job.id,
    kind: job.kind,
    priority: job.priority,
    status: statusOf(job),
    trigger_reason: job.trigger_reason,
    idempotency_key: job.idempotency_key,
    round_count: job.round_count,
    max_rounds: job.max_rounds,
    tokens_spent: job.tokens_spent,
    snapshot_version: job.snapshot_version,
    release_bundle_id: job.release_bundle_id,
    revision: job.revision,
    created_at: job.created_at,
    updated_at: job.updated_at,
  };
}

function stepStatus(index, jobStatus) {
  if (jobStatus === 'queued') return 'pending';
  if (jobStatus === 'running') return index < 2 ? 'completed' : index === 2 ? 'running' : 'pending';
  if (jobStatus === 'awaiting_approval') return index === 6 ? 'awaiting_approval' : 'completed';
  if (jobStatus === 'canary_observing') return index === 6 ? 'canary_observing' : 'completed';
  if (jobStatus === 'completed') return 'completed';
  if (jobStatus === 'paused_budget') return index < 4 ? 'completed' : 'skipped';
  if (jobStatus === 'failed') return index < 3 ? 'completed' : index === 3 ? 'failed' : 'skipped';
  if (jobStatus === 'rolled_back') return 'completed';
  return 'pending';
}

function stepsOf(job, jobStatus) {
  return ROLES.map((role, index) => {
    const status = stepStatus(index, jobStatus);
    const started = status !== 'pending';
    return {
      role: role.role,
      status,
      attempt: !started ? 0 : status === 'failed' ? 2 : 1,
      idempotency_key: `${job.idempotency_key}-${role.role}`,
      input_summary: started ? role.input : null,
      output_summary: started && status !== 'skipped' ? role.output : null,
      updated_at: started ? job.updated_at : null,
    };
  });
}

function detailOf(job) {
  const status = statusOf(job);
  return {
    ...summaryOf(job),
    steps: stepsOf(job, status),
    approvals: job.approvals,
    canary: job.canary,
    l4_dag: job.l4_dag,
    cross_domain_alignment: job.cross_domain_alignment,
    failures: job.failures,
    notes: job.notes,
  };
}

function overviewOf(identity) {
  return {
    clock_now: CLOCK_NOW,
    budget: BUDGET,
    triggers: TRIGGERS,
    eval_assets: { total_questions: 1040, domains: DOMAINS },
    age_evaluation: AGE_EVALUATION,
    permissions: {
      can_trigger: identity.canTrigger,
      can_rollback: identity.canRollback,
      approvable_domains: identity.approvableDomains,
    },
  };
}

function createJob(body, idempotencyKey) {
  jobSequence += 1;
  const id = `job-sample-${jobSequence}`;
  const crossDomain = body.kind === 'cross_domain_roi_demo';
  const highPriority = body.kind === 'high_priority_event';
  const reason = crossDomain
    ? '经营＋员工跨域投入产出演示：区域投入产出偏低分析'
    : highPriority
      ? `高优事件：${body.event_type ?? '未指定事件'}${body.domain ? `（业务域 ${body.domain}）` : ''}${
          body.accuracy_drop_pp !== undefined ? `，下滑 ${body.accuracy_drop_pp} pp` : ''
        }`
      : '常规批次：累计有效轨迹或 Checkpoint 周期触发';
  const job = {
    id,
    kind: body.kind,
    priority: highPriority || crossDomain ? 'high' : 'normal',
    status: 'queued',
    target: crossDomain ? 'awaiting_approval' : 'completed',
    trigger_reason: reason,
    idempotency_key: idempotencyKey,
    round_count: 1,
    max_rounds: 8,
    tokens_spent: 0,
    snapshot_version: 'D_iter8_demo',
    release_bundle_id: crossDomain ? 'R_demo_004' : 'R_demo_003',
    revision: 1,
    created_at: CLOCK_NOW,
    updated_at: CLOCK_NOW,
    createdAtMs: Date.now(),
    settled: false,
    approvals: crossDomain ? [approvalRow('operation_360'), approvalRow('hr_360')] : [],
    canary: null,
    l4_dag: crossDomain || body.kind === 'regular_batch' ? L4_DAG : null,
    cross_domain_alignment: crossDomain ? ALIGNMENT : null,
    failures: [],
    notes: crossDomain
      ? ['等待经营 360 与员工 360 双 Owner 签批；签批齐备后进入 10% 灰度与模拟 24 小时观察。']
      : ['确定性门控判定 ACCEPT_AUTO_PUBLISH：纯 L1 经验进化，随主流量发布。'],
  };
  JOBS.set(id, job);
  return job;
}

function applyApproval(job, domain, decision, reason, actor) {
  const approval = job.approvals.find((item) => item.domain === domain);
  if (!approval) return null;
  approval.status = decision === 'approve' ? 'approved' : 'rejected';
  approval.actor = actor;
  approval.reason = reason;
  approval.decided_at = CLOCK_NOW;
  job.revision += 1;
  job.updated_at = CLOCK_NOW;
  if (job.approvals.some((item) => item.status === 'rejected')) {
    job.status = 'failed';
    job.settled = true;
    job.failures = [{ id: 'owner_rejected', detail: `业务域 ${domain} 的 Owner 拒绝签批：${reason}` }];
    job.notes = ['双 Owner 签批未通过，候选退役。'];
    return job;
  }
  if (job.approvals.every((item) => item.status === 'approved')) {
    job.status = 'canary_observing';
    job.settled = true;
    job.canary = {
      release_id: job.release_bundle_id ?? 'R_demo_004',
      weight_percent: 10,
      started_at: CLOCK_NOW,
      observe_hours_required: 24,
      observe_hours_elapsed: 0,
      ready_to_promote: false,
    };
    job.notes = ['双 Owner 签批齐备：进入 10% 灰度，模拟时钟观察满 24 小时后方可全量。'];
  }
  return job;
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** 不指定目标时回到上一个稳定发布包：既不回到正在灰度的候选，也不回到被回滚的发布包本身。 */
function defaultTarget(subjectId) {
  if (previousStableId && previousStableId !== subjectId && VERSIONS.has(previousStableId)) {
    return previousStableId;
  }
  const candidate = [...VERSIONS.values()].find(
    (entry) => entry.release_id !== subjectId && entry.status !== 'canary' && entry.status !== 'rolled_back',
  );
  return candidate ? candidate.release_id : null;
}

async function rollbackVersion(releaseId, targetReleaseId) {
  const subject = VERSIONS.get(releaseId);
  const targetId = targetReleaseId ?? defaultTarget(releaseId);
  const target = targetId ? VERSIONS.get(targetId) : null;
  if (!subject || !target) return null;
  const previous = activeReleaseId;
  const started = Date.now();
  await sleep(120);
  for (const entry of VERSIONS.values()) {
    if (entry.release_id === targetId) {
      entry.status = 'active';
      entry.weight_percent = 100;
      entry.can_rollback = true;
    } else {
      entry.status = entry.release_id === releaseId ? 'rolled_back' : 'retired';
      entry.weight_percent = 0;
      entry.can_rollback = false;
    }
    entry.revision += 1;
    entry.updated_at = CLOCK_NOW;
  }
  previousStableId = releaseId;
  activeReleaseId = targetId;
  auditSequence += 1;
  return {
    release: { ...target },
    previous_release_id: previous,
    rollback_duration_ms: Date.now() - started,
    audit_id: `audit-sample-${auditSequence}`,
  };
}

async function readBody(req) {
  const chunks = [];
  for await (const chunk of req) chunks.push(chunk);
  const text = Buffer.concat(chunks).toString('utf8');
  if (!text) return {};
  try {
    return JSON.parse(text);
  } catch {
    return null;
  }
}

function proxy(req, res) {
  const target = new URL(req.url, UPSTREAM);
  const headers = { ...req.headers, host: target.host };
  const upstream = httpRequest(
    {
      hostname: target.hostname,
      port: target.port,
      path: target.pathname + target.search,
      method: req.method,
      headers,
    },
    (upstreamRes) => {
      res.writeHead(upstreamRes.statusCode ?? 502, upstreamRes.headers);
      upstreamRes.pipe(res);
    },
  );
  upstream.on('error', (cause) => {
    send(res, 502, { detail: `样例服务无法连接真实后端：${cause.message}` });
  });
  req.pipe(upstream);
}

async function serveStatic(req, res) {
  const url = new URL(req.url, 'http://sample.local');
  const relative = normalize(decodeURIComponent(url.pathname)).replace(/^([/\\])+/, '');
  const candidate = join(DIST, relative);
  const target = relative && candidate.startsWith(DIST + sep) ? candidate : join(DIST, 'index.html');
  try {
    const body = await readFile(target);
    res.writeHead(200, {
      'Content-Type': CONTENT_TYPES[extname(target)] ?? 'application/octet-stream',
      'Content-Length': body.length,
    });
    res.end(body);
  } catch {
    try {
      const fallback = await readFile(join(DIST, 'index.html'));
      res.writeHead(200, { 'Content-Type': CONTENT_TYPES['.html'], 'Content-Length': fallback.length });
      res.end(fallback);
    } catch {
      res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('web/dist 不存在，请先构建前端。');
    }
  }
}

function requireIdentity(req, res) {
  const identity = identityOf(req);
  if (!identity) {
    send(res, 401, { detail: '凭据缺失或无效' });
    return null;
  }
  if (!identity.canRead) {
    send(res, 403, { detail: '当前身份或租户没有调度入口授权' });
    return null;
  }
  return identity;
}

function idempotencyKeyOf(req, res) {
  const key = req.headers['idempotency-key'];
  if (typeof key !== 'string' || key.trim().length < IDEMPOTENCY_MIN) {
    send(res, 422, { detail: `写请求必须携带 >= ${IDEMPOTENCY_MIN} 字符的 Idempotency-Key` });
    return null;
  }
  return key.trim();
}

function replayOf(res, identity, key, fingerprint) {
  const recorded = IDEMPOTENCY.get(key);
  if (!recorded) return null;
  if (recorded.actor !== identity.subject) {
    send(res, 403, { detail: '幂等键属于另一签名身份' });
    return 'handled';
  }
  if (recorded.fingerprint !== fingerprint) {
    send(res, 409, { detail: '幂等键已被另一请求体占用' });
    return 'handled';
  }
  return recorded;
}

function failOnce(res) {
  if (!failNextWrite) return false;
  failNextWrite = false;
  send(res, 503, { detail: '样例注入：写入口暂时不可用，可用同一幂等键重试' });
  return true;
}

async function handleControl(req, res, url) {
  if (url.pathname === '/__sample/stale' && req.method === 'POST') {
    for (const job of JOBS.values()) job.revision += 1;
    for (const entry of VERSIONS.values()) entry.revision += 1;
    return send(res, 200, { detail: '样例：任务与版本修订号已前进' });
  }
  if (url.pathname === '/__sample/fail-next-write' && req.method === 'POST') {
    failNextWrite = true;
    return send(res, 200, { detail: '样例：下一次写请求返回 503' });
  }
  return send(res, 404, { detail: '未知样例控制入口' });
}

async function handleApi(req, res, url) {
  const path = url.pathname;

  if (path.startsWith('/__sample/')) return handleControl(req, res, url);

  if (path === '/api/scheduler/overview' && req.method === 'GET') {
    const identity = requireIdentity(req, res);
    if (!identity) return undefined;
    return send(res, 200, overviewOf(identity));
  }

  if (path === '/api/scheduler/jobs' && req.method === 'GET') {
    const identity = requireIdentity(req, res);
    if (!identity) return undefined;
    return send(res, 200, { jobs: [...JOBS.values()].map(summaryOf) });
  }

  if (path === '/api/scheduler/triggers' && req.method === 'POST') {
    const identity = requireIdentity(req, res);
    if (!identity) return undefined;
    if (!identity.canTrigger) return send(res, 403, { detail: '当前身份没有触发权限' });
    const key = idempotencyKeyOf(req, res);
    if (!key) return undefined;
    const body = await readBody(req);
    if (body === null) return send(res, 422, { detail: '请求体不是合法 JSON' });
    const keys = Object.keys(body);
    if (keys.some((item) => !TRIGGER_BODY_KEYS.has(item))) {
      return send(res, 422, { detail: '请求体含契约未定义的字段' });
    }
    if (typeof body.kind !== 'string' || !TRIGGER_KINDS.has(body.kind)) {
      return send(res, 422, { detail: 'kind 必须是 regular_batch／high_priority_event／cross_domain_roi_demo' });
    }
    if (body.event_type !== undefined && !EVENT_TYPES.has(body.event_type)) {
      return send(res, 422, { detail: 'event_type 取值无效' });
    }
    if (body.accuracy_drop_pp !== undefined && typeof body.accuracy_drop_pp !== 'number') {
      return send(res, 422, { detail: 'accuracy_drop_pp 必须是数字' });
    }
    if (body.kind === 'high_priority_event' && body.event_type === undefined) {
      return send(res, 422, { detail: '高优事件必须给出 event_type' });
    }
    const fingerprint = `${req.method} ${path} ${JSON.stringify(body)}`;
    const recorded = replayOf(res, identity, key, fingerprint);
    if (recorded === 'handled') return undefined;
    if (recorded) return send(res, 200, { job: detailOf(JOBS.get(recorded.jobId)), replayed: true });
    if (failOnce(res)) return undefined;
    const job = createJob(body, key);
    IDEMPOTENCY.set(key, { actor: identity.subject, fingerprint, jobId: job.id });
    return send(res, 200, { job: detailOf(job), replayed: false });
  }

  const jobMatch = /^\/api\/scheduler\/jobs\/([^/]+)$/.exec(path);
  if (jobMatch && req.method === 'GET') {
    const identity = requireIdentity(req, res);
    if (!identity) return undefined;
    const job = JOBS.get(decodeURIComponent(jobMatch[1]));
    if (!job) return send(res, 404, { detail: '任务不存在或当前身份不可见' });
    return send(res, 200, detailOf(job));
  }

  const approveMatch = /^\/api\/scheduler\/jobs\/([^/]+)\/approve$/.exec(path);
  if (approveMatch && req.method === 'POST') {
    const identity = requireIdentity(req, res);
    if (!identity) return undefined;
    const key = idempotencyKeyOf(req, res);
    if (!key) return undefined;
    const job = JOBS.get(decodeURIComponent(approveMatch[1]));
    if (!job) return send(res, 404, { detail: '任务不存在或当前身份不可见' });
    const body = await readBody(req);
    if (body === null) return send(res, 422, { detail: '请求体不是合法 JSON' });
    if (Object.keys(body).some((item) => !APPROVE_BODY_KEYS.has(item))) {
      return send(res, 422, { detail: '请求体含契约未定义的字段' });
    }
    if (body.decision !== 'approve' && body.decision !== 'reject') {
      return send(res, 422, { detail: 'decision 必须是 approve 或 reject' });
    }
    if (typeof body.domain !== 'string' || !body.domain) {
      return send(res, 422, { detail: 'domain 不能为空' });
    }
    if (typeof body.reason !== 'string' || !body.reason) {
      return send(res, 422, { detail: 'reason 不能为空' });
    }
    if (!Number.isInteger(body.expected_revision)) {
      return send(res, 422, { detail: 'expected_revision 必须是整数' });
    }
    if (!identity.approvableDomains.includes(body.domain)) {
      return send(res, 403, { detail: '当前身份不是该业务域的 Owner，无签批权' });
    }
    if (!job.approvals.some((item) => item.domain === body.domain)) {
      return send(res, 404, { detail: '该任务没有这个业务域的审批项' });
    }
    const fingerprint = `${req.method} ${path} ${JSON.stringify(body)}`;
    const recorded = replayOf(res, identity, key, fingerprint);
    if (recorded === 'handled') return undefined;
    if (recorded) return send(res, 200, { job: detailOf(JOBS.get(recorded.jobId)), replayed: true });
    if (body.expected_revision !== job.revision) {
      return send(res, 409, { detail: `修订号陈旧：服务端当前修订号 ${job.revision}` });
    }
    const currentStatus = statusOf(job);
    if (currentStatus !== 'awaiting_approval') {
      return send(res, 409, { detail: `任务当前状态不支持签批：服务端状态 ${currentStatus}` });
    }
    if (failOnce(res)) return undefined;
    applyApproval(job, body.domain, body.decision, body.reason, identity.subject);
    IDEMPOTENCY.set(key, { actor: identity.subject, fingerprint, jobId: job.id });
    return send(res, 200, { job: detailOf(job), replayed: false });
  }

  if (path === '/api/scheduler/versions' && req.method === 'GET') {
    const identity = requireIdentity(req, res);
    if (!identity) return undefined;
    return send(res, 200, {
      active_release_id: activeReleaseId,
      history: [...VERSIONS.values()].map((entry) => ({ ...entry })),
    });
  }

  const rollbackMatch = /^\/api\/scheduler\/versions\/([^/]+)\/rollback$/.exec(path);
  if (rollbackMatch && req.method === 'POST') {
    const identity = requireIdentity(req, res);
    if (!identity) return undefined;
    if (!identity.canRollback) return send(res, 403, { detail: '当前身份没有发布回滚权限' });
    const key = idempotencyKeyOf(req, res);
    if (!key) return undefined;
    const releaseId = decodeURIComponent(rollbackMatch[1]);
    const subject = VERSIONS.get(releaseId);
    if (!subject) return send(res, 404, { detail: '发布包不存在或当前身份不可见' });
    const body = await readBody(req);
    if (body === null) return send(res, 422, { detail: '请求体不是合法 JSON' });
    if (Object.keys(body).some((item) => !ROLLBACK_BODY_KEYS.has(item))) {
      return send(res, 422, { detail: '请求体含契约未定义的字段' });
    }
    if (typeof body.reason !== 'string' || !body.reason) {
      return send(res, 422, { detail: 'reason 不能为空' });
    }
    if (!Number.isInteger(body.expected_revision)) {
      return send(res, 422, { detail: 'expected_revision 必须是整数' });
    }
    if (body.target_release_id !== undefined && !VERSIONS.has(body.target_release_id)) {
      return send(res, 404, { detail: '回滚目标发布包不存在或当前身份不可见' });
    }
    if (subject.can_rollback !== true) {
      return send(res, 403, { detail: '服务端判定该发布包当前不可回滚' });
    }
    const fingerprint = `${req.method} ${path} ${JSON.stringify(body)}`;
    const recorded = replayOf(res, identity, key, fingerprint);
    if (recorded === 'handled') return undefined;
    if (recorded) return send(res, 200, { ...recorded.payload, replayed: true });
    if (body.expected_revision !== subject.revision) {
      return send(res, 409, { detail: `修订号陈旧：服务端当前修订号 ${subject.revision}` });
    }
    if (failOnce(res)) return undefined;
    const payload = await rollbackVersion(releaseId, body.target_release_id);
    if (!payload) return send(res, 404, { detail: '回滚目标发布包不存在或当前身份不可见' });
    IDEMPOTENCY.set(key, { actor: identity.subject, fingerprint, payload });
    return send(res, 200, { ...payload, replayed: false });
  }

  return proxy(req, res);
}

const server = createServer((req, res) => {
  const url = new URL(req.url ?? '/', 'http://sample.local');
  if (url.pathname.startsWith('/api/') || url.pathname.startsWith('/__sample/')) {
    handleApi(req, res, url).catch((cause) => {
      send(res, 500, { detail: `样例服务内部错误：${cause instanceof Error ? cause.message : String(cause)}` });
    });
    return;
  }
  serveStatic(req, res).catch(() => {
    res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('样例服务读取静态资源失败。');
  });
});

server.listen(PORT, '127.0.0.1', () => {
  process.stdout.write(`D08 样例服务已启动：http://127.0.0.1:${PORT}（上游 ${UPSTREAM}）\n`);
});
