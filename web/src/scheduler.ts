/**
 * 调度与四域演示与同源后端之间的唯一接口层（迭代 8）。
 *
 * 身份与权限
 * - 七个入口（概览、任务队列、触发、任务详情、签批、版本历史、回滚）都带 `Authorization: Bearer <Demo 凭据>`；
 *   凭据由调用方传入，只存在于当前页面会话，本模块不写持久化存储、URL 或静态资源。
 * - 能否触发、能否回滚、可签批哪些业务域、可见哪些任务与发布包，全部由服务端按已验证身份、租户与授权判定；
 *   请求体只有触发类型／事件／业务域／下滑幅度、签批业务域与决定、理由与 `expected_revision`，
 *   不带任何身份、租户、状态或时刻字段。模拟时钟只读服务端 `clock_now`，调用方无法自带时刻。
 * - 401 → `unauthenticated`，403 → `forbidden`（含越权、跨租户与跨身份复用幂等键），
 *   404 → `not_found`（未知或不可见按不存在处理），409 → `conflict`（陈旧修订号或同主体同键换体），
 *   422 → `invalid_input`（非法输入或缺 `Idempotency-Key`），其余（含 5xx）→ `unavailable`。
 *
 * 状态机
 * - 任务状态取值由契约枚举为八种，原样保留；`jobPhaseOf` 只做展示归类，未知取值归 `unknown`——
 *   既不当终态也不当通过，调用方据此停止轮询并原样展示该取值。
 *
 * 载荷
 * - 契约逐项规定的字段按类型严格读取，违反即 `invalid`，不静默补齐；任务与发布包上"运行起来才有值"的
 *   字段（快照版本、发布包、步骤摘要、审批人与决定时刻）按可空读取，空值原样保留。
 * - `canary`／`l4_dag`／`cross_domain_alignment` 是"已生成才有"的结构：`null` 或缺省一律保留为 `null`，
 *   由页面显示"服务端尚未生成"，不从空值或示意数据推断放行。
 * - 契约未规定条目形态的列表与映射（业务域、区域、算子、DAG 节点）统一成"标签 + 其余字段行"：
 *   既不猜语义，也不拒绝后端追加的向后兼容字段。
 * - 授权位（`can_trigger`／`can_rollback`／`can_rollback` 等布尔）缺失时保留为 `null`：页面不据此渲染任何
 *   授权入口，也不把它当作放行。
 *
 * 幂等
 * - 三个 POST 必须带 `Idempotency-Key`（至少 4 个字符）：调用方按"一次操作"生成并原样重放，
 *   同一次操作的重试复用同一键，新的操作换新键。本模块不缓存、不去重，重放安全由服务端保证。
 * - 成功信封 `{job, replayed}`／`{release, previous_release_id, rollback_duration_ms, audit_id, replayed}`
 *   形状不符按 `invalid` 处理，不静默降级。
 */

import { describeError, isRecord, readErrorDetail, type JsonRecord } from './http';
import {
  asRecord,
  ContractError,
  formatValue,
  parseJson,
  readArray,
  readBoolean,
  readInteger,
  readNullableString,
  readOptionalArray,
  readString,
  rowsOf,
  type Entry,
  type FieldRow,
  type StatusTone,
} from './records';

export type { Entry, FieldRow };

const IDEMPOTENCY_MIN = 4;

/** 契约枚举的触发类型与事件类型：页面只提交已登记取值，不自造请求体字段。 */
export type TriggerKind = 'regular_batch' | 'high_priority_event' | 'cross_domain_roi_demo';
export type EventType = 'ddl_change' | 'metric_release' | 'accuracy_drop';
export type ApprovalDecision = 'approve' | 'reject';

export const TRIGGER_KINDS: TriggerKind[] = ['regular_batch', 'high_priority_event', 'cross_domain_roi_demo'];
export const EVENT_TYPES: EventType[] = ['ddl_change', 'metric_release', 'accuracy_drop'];
export const APPROVAL_DECISIONS: ApprovalDecision[] = ['approve', 'reject'];

export const TRIGGER_KIND_TEXT: Record<TriggerKind, string> = {
  regular_batch: '常规批次',
  high_priority_event: '高优事件',
  cross_domain_roi_demo: '经营＋员工跨域投入产出 Demo',
};

export const EVENT_TYPE_TEXT: Record<EventType, string> = {
  ddl_change: '数据源 Schema DDL 变更',
  metric_release: '核心指标口径发布',
  accuracy_drop: '单业务域日准确率骤降',
};

export function isTriggerKind(value: string): value is TriggerKind {
  return (TRIGGER_KINDS as string[]).includes(value);
}

export function isEventType(value: string): value is EventType {
  return (EVENT_TYPES as string[]).includes(value);
}

export type JobPhase =
  | 'queued'
  | 'running'
  | 'awaiting_approval'
  | 'canary_observing'
  | 'completed'
  | 'paused_budget'
  | 'failed'
  | 'rolled_back'
  | 'unknown';

const JOB_PHASES: Exclude<JobPhase, 'unknown'>[] = [
  'queued',
  'running',
  'awaiting_approval',
  'canary_observing',
  'completed',
  'paused_budget',
  'failed',
  'rolled_back',
];

export const JOB_PHASE_TEXT: Record<JobPhase, string> = {
  queued: '排队中',
  running: '运行中',
  awaiting_approval: '待双 Owner 签批',
  canary_observing: '灰度观察中',
  completed: '已完成',
  paused_budget: '预算熔断暂停',
  failed: '已失败',
  rolled_back: '已回滚',
  unknown: '未识别状态',
};

const JOB_PHASE_TONES: Record<JobPhase, StatusTone> = {
  queued: 'neutral',
  running: 'neutral',
  awaiting_approval: 'neutral',
  canary_observing: 'neutral',
  completed: 'pass',
  paused_budget: 'fail',
  failed: 'fail',
  rolled_back: 'neutral',
  unknown: 'neutral',
};

export function jobPhaseOf(status: string): JobPhase {
  const token = status.trim().toLowerCase();
  return (JOB_PHASES as string[]).includes(token) ? (token as JobPhase) : 'unknown';
}

export function jobTone(status: string): StatusTone {
  return JOB_PHASE_TONES[jobPhaseOf(status)];
}

/** 排队、运行与灰度观察由 Worker 推进。等待人工签批时停止轮询，保留表单草稿。 */
export function isActiveJobPhase(phase: JobPhase): boolean {
  return phase === 'queued' || phase === 'running' || phase === 'canary_observing';
}

export type BudgetView = {
  monthly_token_limit: number;
  tokens_used: number;
  usage_ratio: number;
  warning_threshold: number;
  warning_active: boolean | null;
  paused_regular: boolean | null;
  max_rounds: number;
};

export type TriggersView = {
  trajectory_threshold: number;
  trajectories_since_checkpoint: number;
  days_threshold: number;
  days_since_checkpoint: number;
  accuracy_drop_threshold_pp: number;
};

export type EvalAssetsView = { total_questions: number; domains: Entry[] };

export type AgeEvaluationView = {
  evaluated: boolean | null;
  threshold_hops: number;
  max_observed_hops: number | null;
  recommendation: string | null;
  rationale: string | null;
};

export type PermissionsView = {
  can_trigger: boolean | null;
  can_rollback: boolean | null;
  approvable_domains: string[];
};

export type SchedulerOverview = {
  clock_now: string;
  budget: BudgetView;
  triggers: TriggersView;
  eval_assets: EvalAssetsView;
  age_evaluation: AgeEvaluationView;
  permissions: PermissionsView;
};

export type JobSummary = {
  id: string;
  kind: string;
  priority: string;
  status: string;
  phase: JobPhase;
  trigger_reason: string;
  idempotency_key: string;
  round_count: number;
  max_rounds: number;
  tokens_spent: number;
  snapshot_version: string | null;
  release_bundle_id: string | null;
  revision: number;
  created_at: string;
  updated_at: string;
};

export type JobStep = {
  role: string;
  status: string;
  attempt: number;
  idempotency_key: string;
  input_summary: string | null;
  output_summary: string | null;
  updated_at: string | null;
};

export type JobApproval = {
  domain: string;
  required_role: string;
  status: string;
  actor: string | null;
  reason: string | null;
  decided_at: string | null;
};

export type CanaryView = {
  release_id: string;
  weight_percent: number;
  started_at: string;
  observe_hours_required: number;
  observe_hours_elapsed: number;
  ready_to_promote: boolean | null;
};

export type L4DagView = {
  operators: Entry[];
  nodes: Entry[];
  validated: boolean | null;
  rows: FieldRow[];
};

export type CrossDomainAlignmentView = {
  domains: Entry[];
  time_grain: string | null;
  org_scope_aligned: boolean | null;
  regions: Entry[];
  rows: FieldRow[];
};

export type JobDetail = JobSummary & {
  steps: JobStep[];
  approvals: JobApproval[];
  canary: CanaryView | null;
  l4_dag: L4DagView | null;
  cross_domain_alignment: CrossDomainAlignmentView | null;
  failures: string[];
  notes: string[];
};

export type VersionEntry = {
  release_id: string;
  ontology_version: string | null;
  harness_version: string | null;
  model_version: string | null;
  status: string;
  weight_percent: number;
  revision: number;
  domains: Entry[];
  can_rollback: boolean | null;
  updated_at: string | null;
};

export type VersionHistory = { active_release_id: string | null; history: VersionEntry[] };

/** 触发与签批的成功信封：服务端返回的任务结构 + 重放判定。 */
export type JobOutcome = { job: JobDetail; replayed: boolean };

export type RollbackOutcome = {
  release: VersionEntry;
  previous_release_id: string | null;
  rollback_duration_ms: number;
  audit_id: string;
  replayed: boolean;
};

export type SchedulerFailureKind =
  | 'unauthenticated'
  | 'forbidden'
  | 'not_found'
  | 'conflict'
  | 'invalid_input'
  | 'invalid'
  | 'unavailable';

export class SchedulerError extends Error {
  readonly kind: SchedulerFailureKind;

  constructor(kind: SchedulerFailureKind, message: string) {
    super(message);
    this.name = 'SchedulerError';
    this.kind = kind;
  }
}

export type TriggerInput = {
  kind: TriggerKind;
  eventType?: EventType;
  domain?: string;
  accuracyDropPp?: number;
  idempotencyKey: string;
};

export type ApproveInput = {
  jobId: string;
  domain: string;
  decision: ApprovalDecision;
  reason: string;
  expectedRevision: number;
  idempotencyKey: string;
};

export type RollbackInput = {
  releaseId: string;
  targetReleaseId?: string;
  reason: string;
  expectedRevision: number;
  idempotencyKey: string;
};

export type SchedulerSession = {
  readOverview(signal?: AbortSignal): Promise<SchedulerOverview>;
  listJobs(signal?: AbortSignal): Promise<JobSummary[]>;
  readJob(jobId: string, signal?: AbortSignal): Promise<JobDetail>;
  trigger(input: TriggerInput, signal?: AbortSignal): Promise<JobOutcome>;
  approve(input: ApproveInput, signal?: AbortSignal): Promise<JobOutcome>;
  readVersions(signal?: AbortSignal): Promise<VersionHistory>;
  rollback(input: RollbackInput, signal?: AbortSignal): Promise<RollbackOutcome>;
};

function toSchedulerError(cause: unknown): SchedulerError {
  if (cause instanceof SchedulerError) return cause;
  if (cause instanceof ContractError) return new SchedulerError('invalid', cause.message);
  return new SchedulerError('unavailable', describeError(cause));
}

function readNumber(source: JsonRecord, key: string, context: string): number {
  const value = source[key];
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    throw new ContractError(`${context}.${key} 缺失或不是数字`);
  }
  return value;
}

function readNullableNumber(source: JsonRecord, key: string, context: string): number | null {
  const value = source[key];
  if (value === null || value === undefined) return null;
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    throw new ContractError(`${context}.${key} 不是数字或 null`);
  }
  return value;
}

/** 授权与判定布尔位：缺失或 null 保留为 null，非布尔取值按契约违反处理。 */
function readFlag(source: JsonRecord, key: string, context: string): boolean | null {
  const value = source[key];
  if (value === null || value === undefined) return null;
  if (typeof value !== 'boolean') throw new ContractError(`${context}.${key} 不是布尔值或 null`);
  return value;
}

/** 契约未规定取值形态的标量：字符串原样保留，其他取值按可展示文本保留，缺失为 null。 */
function readLooseText(source: JsonRecord, key: string): string | null {
  const value = source[key];
  if (value === null || value === undefined || value === '') return null;
  return typeof value === 'string' ? value : formatValue(value);
}

const LIST_LABEL_KEYS = ['label', 'name', 'title', 'id', 'key', 'role', 'operator', 'node', 'node_id'];

/**
 * 契约未规定条目形态的列表或映射（业务域、区域、算子、DAG 节点）→ "标签 + 其余字段行"。
 * 字符串条目只留标签，对象条目保留标签键以外的字段，映射按键展开；不猜语义、不补默认值。
 */
function labeledList(value: unknown, context: string): Entry[] {
  if (value === null || value === undefined) return [];
  if (Array.isArray(value)) {
    return value.map((item, index) => {
      const itemContext = `${context}[${index}]`;
      if (typeof item === 'string') return { label: item, rows: [] };
      if (!isRecord(item)) return { label: itemContext, rows: [{ label: 'value', value: formatValue(item) }] };
      const labelKey = LIST_LABEL_KEYS.find((key) => typeof item[key] === 'string' && item[key] !== '');
      return {
        label: labelKey ? String(item[labelKey]) : itemContext,
        rows: rowsOf(item, labelKey ? [labelKey] : []),
      };
    });
  }
  if (isRecord(value)) {
    return Object.entries(value).map(([key, item]) => ({
      label: key,
      rows: isRecord(item) ? rowsOf(item) : [{ label: 'value', value: formatValue(item) }],
    }));
  }
  return [{ label: context, rows: [{ label: 'value', value: formatValue(value) }] }];
}

const DOMAIN_ID_KEYS = ['id', 'domain', 'name', 'label'];

/** 业务域标识列表：字符串原样取用，对象条目取 id／domain／name／label 之一；缺失或 null 视为空列表。 */
function domainIds(value: unknown, context: string): string[] {
  if (value === null || value === undefined) return [];
  if (!Array.isArray(value)) throw new ContractError(`${context} 不是数组或 null`);
  return value.map((item, index) => {
    if (typeof item === 'string') return item;
    if (isRecord(item)) {
      for (const key of DOMAIN_ID_KEYS) {
        const candidate = item[key];
        if (typeof candidate === 'string' && candidate !== '') return candidate;
      }
    }
    throw new ContractError(`${context}[${index}] 不是业务域标识`);
  });
}

function noteTexts(value: unknown): string[] {
  if (typeof value === 'string') return value === '' ? [] : [value];
  if (!Array.isArray(value)) return [];
  return value.filter((item) => item !== null && item !== undefined && item !== '').map((item) => formatValue(item));
}

function failureTexts(value: unknown): string[] {
  if (!Array.isArray(value)) return [];
  return value
    .map((item) => {
      if (!isRecord(item)) return item === null || item === undefined || item === '' ? '' : formatValue(item);
      const id = typeof item.id === 'string' ? item.id : typeof item.code === 'string' ? item.code : null;
      const detail =
        typeof item.detail === 'string'
          ? item.detail
          : typeof item.message === 'string'
            ? item.message
            : typeof item.reason === 'string'
              ? item.reason
              : null;
      if (id && detail) return `${id}：${detail}`;
      return detail ?? id ?? formatValue(item);
    })
    .filter((text) => text !== '');
}

function parseBudget(value: unknown, context: string): BudgetView {
  const source = asRecord(value, context);
  return {
    monthly_token_limit: readNumber(source, 'monthly_token_limit', context),
    tokens_used: readNumber(source, 'tokens_used', context),
    usage_ratio: readNumber(source, 'usage_ratio', context),
    warning_threshold: readNumber(source, 'warning_threshold', context),
    warning_active: readFlag(source, 'warning_active', context),
    paused_regular: readFlag(source, 'paused_regular', context),
    max_rounds: readNumber(source, 'max_rounds', context),
  };
}

function parseTriggers(value: unknown, context: string): TriggersView {
  const source = asRecord(value, context);
  return {
    trajectory_threshold: readNumber(source, 'trajectory_threshold', context),
    trajectories_since_checkpoint: readNumber(source, 'trajectories_since_checkpoint', context),
    days_threshold: readNumber(source, 'days_threshold', context),
    days_since_checkpoint: readNumber(source, 'days_since_checkpoint', context),
    accuracy_drop_threshold_pp: readNumber(source, 'accuracy_drop_threshold_pp', context),
  };
}

function parseEvalAssets(value: unknown, context: string): EvalAssetsView {
  const source = asRecord(value, context);
  return {
    total_questions: readNumber(source, 'total_questions', context),
    domains: labeledList(source.domains, `${context}.domains`),
  };
}

function parseAgeEvaluation(value: unknown, context: string): AgeEvaluationView {
  const source = asRecord(value, context);
  return {
    evaluated: readFlag(source, 'evaluated', context),
    threshold_hops: readNumber(source, 'threshold_hops', context),
    max_observed_hops: readNullableNumber(source, 'max_observed_hops', context),
    recommendation: readNullableString(source, 'recommendation', context),
    rationale: readNullableString(source, 'rationale', context),
  };
}

function parsePermissions(value: unknown, context: string): PermissionsView {
  const source = asRecord(value, context);
  return {
    can_trigger: readFlag(source, 'can_trigger', context),
    can_rollback: readFlag(source, 'can_rollback', context),
    approvable_domains: domainIds(source.approvable_domains, `${context}.approvable_domains`),
  };
}

function parseOverview(value: unknown, context = 'SchedulerOverview'): SchedulerOverview {
  const source = asRecord(value, context);
  return {
    clock_now: readString(source, 'clock_now', context),
    budget: parseBudget(source.budget, `${context}.budget`),
    triggers: parseTriggers(source.triggers, `${context}.triggers`),
    eval_assets: parseEvalAssets(source.eval_assets, `${context}.eval_assets`),
    age_evaluation: parseAgeEvaluation(source.age_evaluation, `${context}.age_evaluation`),
    permissions: parsePermissions(source.permissions, `${context}.permissions`),
  };
}

function parseJobSummary(value: unknown, context: string): JobSummary {
  const source = asRecord(value, context);
  const status = readString(source, 'status', context);
  return {
    id: readString(source, 'id', context),
    kind: readString(source, 'kind', context),
    priority: readString(source, 'priority', context),
    status,
    phase: jobPhaseOf(status),
    trigger_reason: readString(source, 'trigger_reason', context),
    idempotency_key: readString(source, 'idempotency_key', context),
    round_count: readNumber(source, 'round_count', context),
    max_rounds: readNumber(source, 'max_rounds', context),
    tokens_spent: readNumber(source, 'tokens_spent', context),
    snapshot_version: readNullableString(source, 'snapshot_version', context),
    release_bundle_id: readNullableString(source, 'release_bundle_id', context),
    revision: readInteger(source, 'revision', context),
    created_at: readString(source, 'created_at', context),
    updated_at: readString(source, 'updated_at', context),
  };
}

function parseStep(value: unknown, context: string): JobStep {
  const source = asRecord(value, context);
  return {
    role: readString(source, 'role', context),
    status: readString(source, 'status', context),
    attempt: readNumber(source, 'attempt', context),
    idempotency_key: readString(source, 'idempotency_key', context),
    input_summary: readNullableString(source, 'input_summary', context),
    output_summary: readNullableString(source, 'output_summary', context),
    updated_at: readNullableString(source, 'updated_at', context),
  };
}

function parseApproval(value: unknown, context: string): JobApproval {
  const source = asRecord(value, context);
  return {
    domain: readString(source, 'domain', context),
    required_role: readString(source, 'required_role', context),
    status: readString(source, 'status', context),
    actor: readNullableString(source, 'actor', context),
    reason: readNullableString(source, 'reason', context),
    decided_at: readNullableString(source, 'decided_at', context),
  };
}

function parseCanary(value: unknown, context: string): CanaryView | null {
  if (value === null || value === undefined) return null;
  const source = asRecord(value, context);
  return {
    release_id: readString(source, 'release_id', context),
    weight_percent: readNumber(source, 'weight_percent', context),
    started_at: readString(source, 'started_at', context),
    observe_hours_required: readNumber(source, 'observe_hours_required', context),
    observe_hours_elapsed: readNumber(source, 'observe_hours_elapsed', context),
    ready_to_promote: readFlag(source, 'ready_to_promote', context),
  };
}

function parseL4Dag(value: unknown, context: string): L4DagView | null {
  if (value === null || value === undefined) return null;
  const source = asRecord(value, context);
  return {
    operators: labeledList(source.operators, `${context}.operators`),
    nodes: labeledList(source.nodes, `${context}.nodes`),
    validated: readFlag(source, 'validated', context),
    rows: rowsOf(source, ['operators', 'nodes', 'validated']),
  };
}

function parseAlignment(value: unknown, context: string): CrossDomainAlignmentView | null {
  if (value === null || value === undefined) return null;
  const source = asRecord(value, context);
  return {
    domains: labeledList(source.domains, `${context}.domains`),
    time_grain: readLooseText(source, 'time_grain'),
    org_scope_aligned: readFlag(source, 'org_scope_aligned', context),
    regions: labeledList(source.regions, `${context}.regions`),
    rows: rowsOf(source, ['domains', 'time_grain', 'org_scope_aligned', 'regions']),
  };
}

function parseVersionEntry(value: unknown, context: string): VersionEntry {
  const source = asRecord(value, context);
  return {
    release_id: readString(source, 'release_id', context),
    ontology_version: readNullableString(source, 'ontology_version', context),
    harness_version: readNullableString(source, 'harness_version', context),
    model_version: readNullableString(source, 'model_version', context),
    status: readString(source, 'status', context),
    weight_percent: readNumber(source, 'weight_percent', context),
    revision: readInteger(source, 'revision', context),
    domains: labeledList(source.domains, `${context}.domains`),
    can_rollback: readFlag(source, 'can_rollback', context),
    updated_at: readNullableString(source, 'updated_at', context),
  };
}

function parseJobDetail(value: unknown, context = 'JobDetail'): JobDetail {
  const source = asRecord(value, context);
  return {
    ...parseJobSummary(source, context),
    steps: readOptionalArray(source, 'steps', context).map((item, index) =>
      parseStep(item, `${context}.steps[${index}]`),
    ),
    approvals: readOptionalArray(source, 'approvals', context).map((item, index) =>
      parseApproval(item, `${context}.approvals[${index}]`),
    ),
    canary: parseCanary(source.canary, `${context}.canary`),
    l4_dag: parseL4Dag(source.l4_dag, `${context}.l4_dag`),
    cross_domain_alignment: parseAlignment(source.cross_domain_alignment, `${context}.cross_domain_alignment`),
    failures: failureTexts(source.failures),
    notes: noteTexts(source.notes),
  };
}

function parseJobOutcome(value: unknown, context = 'JobOutcome'): JobOutcome {
  const source = asRecord(value, context);
  return {
    job: parseJobDetail(source.job, `${context}.job`),
    replayed: readBoolean(source, 'replayed', context),
  };
}

function parseRollbackOutcome(value: unknown, context = 'RollbackOutcome'): RollbackOutcome {
  const source = asRecord(value, context);
  return {
    release: parseVersionEntry(source.release, `${context}.release`),
    previous_release_id: readNullableString(source, 'previous_release_id', context),
    rollback_duration_ms: readNumber(source, 'rollback_duration_ms', context),
    audit_id: readString(source, 'audit_id', context),
    replayed: readBoolean(source, 'replayed', context),
  };
}

async function failureFrom(response: Response): Promise<SchedulerError> {
  const detail = await readErrorDetail(response);
  const suffix = detail ? `（${detail}）` : '';
  if (response.status === 401) {
    return new SchedulerError('unauthenticated', `调度接口拒绝访问：凭据缺失或无效${suffix}`);
  }
  if (response.status === 403) {
    return new SchedulerError('forbidden', `当前身份没有该操作权限${suffix}`);
  }
  if (response.status === 404) {
    return new SchedulerError('not_found', `任务或发布包不存在，或当前身份不可见${suffix}`);
  }
  if (response.status === 409) {
    return new SchedulerError('conflict', `提交被拒绝：修订号陈旧或幂等键冲突${suffix}`);
  }
  if (response.status === 422) {
    return new SchedulerError('invalid_input', `提交输入无效${suffix}`);
  }
  return new SchedulerError('unavailable', `请求失败（HTTP ${response.status}）${suffix}`);
}

function requireIdempotencyKey(key: string): void {
  if (key.trim().length < IDEMPOTENCY_MIN) {
    throw new SchedulerError('invalid_input', `Idempotency-Key 至少 ${IDEMPOTENCY_MIN} 个字符`);
  }
}

function requireRevision(expectedRevision: number): void {
  if (!Number.isInteger(expectedRevision)) {
    throw new SchedulerError('invalid_input', 'expected_revision 必须是整数');
  }
}

/** 触发请求体只放该触发类型用得到的字段：`extra="forbid"` 下多余键一律 422。 */
function triggerBody(input: TriggerInput): JsonRecord {
  const body: JsonRecord = { kind: input.kind };
  if (input.kind !== 'high_priority_event') return body;
  if (input.eventType) body.event_type = input.eventType;
  if (input.domain) body.domain = input.domain;
  if (input.accuracyDropPp !== undefined) body.accuracy_drop_pp = input.accuracyDropPp;
  return body;
}

/**
 * 凭据为空时表示匿名访问：不带 `Authorization`，由服务端返回 401。
 */
export function openSchedulerSession(credential: string): SchedulerSession {
  const token = credential.trim();
  const authorization: Record<string, string> = token ? { Authorization: `Bearer ${token}` } : {};

  async function send(
    path: string,
    init: { method?: string; body?: string; idempotencyKey?: string } = {},
    signal?: AbortSignal,
  ): Promise<Response> {
    const headers: Record<string, string> = { Accept: 'application/json', ...authorization };
    if (init.body !== undefined) headers['Content-Type'] = 'application/json';
    if (init.idempotencyKey !== undefined) headers['Idempotency-Key'] = init.idempotencyKey;
    try {
      return await fetch(path, { method: init.method ?? 'GET', headers, body: init.body, signal });
    } catch (cause) {
      if (signal?.aborted) throw cause;
      throw new SchedulerError('unavailable', `无法连接调度接口：${describeError(cause)}`);
    }
  }

  async function readJson(
    path: string,
    init: { method?: string; body?: string; idempotencyKey?: string } = {},
    signal?: AbortSignal,
  ): Promise<unknown> {
    const response = await send(path, init, signal);
    if (!response.ok) throw await failureFrom(response);
    return parseJson(await response.text(), '调度接口响应');
  }

  async function guard<T>(signal: AbortSignal | undefined, run: () => Promise<T>): Promise<T> {
    try {
      return await run();
    } catch (cause) {
      if (signal?.aborted) throw cause;
      throw toSchedulerError(cause);
    }
  }

  return {
    readOverview(signal) {
      return guard(signal, async () => parseOverview(await readJson('/api/scheduler/overview', {}, signal)));
    },

    listJobs(signal) {
      return guard(signal, async () => {
        const payload = asRecord(await readJson('/api/scheduler/jobs', {}, signal), 'JobList');
        return readArray(payload, 'jobs', 'JobList').map((item, index) =>
          parseJobSummary(item, `JobSummary[${index}]`),
        );
      });
    },

    readJob(jobId, signal) {
      return guard(signal, async () =>
        parseJobDetail(await readJson(`/api/scheduler/jobs/${encodeURIComponent(jobId)}`, {}, signal)),
      );
    },

    trigger(input, signal) {
      return guard(signal, async () => {
        requireIdempotencyKey(input.idempotencyKey);
        if (!isTriggerKind(input.kind)) {
          throw new SchedulerError('invalid_input', `未登记的触发类型 ${input.kind}`);
        }
        if (input.eventType !== undefined && !isEventType(input.eventType)) {
          throw new SchedulerError('invalid_input', `未登记的事件类型 ${input.eventType}`);
        }
        return parseJobOutcome(
          await readJson(
            '/api/scheduler/triggers',
            {
              method: 'POST',
              idempotencyKey: input.idempotencyKey,
              body: JSON.stringify(triggerBody(input)),
            },
            signal,
          ),
        );
      });
    },

    approve(input, signal) {
      return guard(signal, async () => {
        requireIdempotencyKey(input.idempotencyKey);
        requireRevision(input.expectedRevision);
        if (!APPROVAL_DECISIONS.includes(input.decision)) {
          throw new SchedulerError('invalid_input', `未登记的签批决定 ${input.decision}`);
        }
        if (!input.domain) throw new SchedulerError('invalid_input', '签批业务域不能为空');
        return parseJobOutcome(
          await readJson(
            `/api/scheduler/jobs/${encodeURIComponent(input.jobId)}/approve`,
            {
              method: 'POST',
              idempotencyKey: input.idempotencyKey,
              body: JSON.stringify({
                domain: input.domain,
                decision: input.decision,
                reason: input.reason,
                expected_revision: input.expectedRevision,
              }),
            },
            signal,
          ),
        );
      });
    },

    readVersions(signal) {
      return guard(signal, async () => {
        const payload = asRecord(await readJson('/api/scheduler/versions', {}, signal), 'VersionHistory');
        return {
          active_release_id: readNullableString(payload, 'active_release_id', 'VersionHistory'),
          history: readArray(payload, 'history', 'VersionHistory').map((item, index) =>
            parseVersionEntry(item, `VersionHistory.history[${index}]`),
          ),
        };
      });
    },

    rollback(input, signal) {
      return guard(signal, async () => {
        requireIdempotencyKey(input.idempotencyKey);
        requireRevision(input.expectedRevision);
        const body: JsonRecord = { reason: input.reason, expected_revision: input.expectedRevision };
        if (input.targetReleaseId) body.target_release_id = input.targetReleaseId;
        return parseRollbackOutcome(
          await readJson(
            `/api/scheduler/versions/${encodeURIComponent(input.releaseId)}/rollback`,
            { method: 'POST', idempotencyKey: input.idempotencyKey, body: JSON.stringify(body) },
            signal,
          ),
        );
      });
    },
  };
}
