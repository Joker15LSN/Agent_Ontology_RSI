/**
 * 治理工单与同源后端之间的唯一接口层（迭代 4）。
 *
 * 身份与权限
 * - 每个入口都带 `Authorization: Bearer <Demo 凭据>`；凭据由调用方传入，只存在于当前页面会话，
 *   本模块不写持久化存储、URL 或静态资源。
 * - 可见队列、详情内引用与可执行动作都由服务端按已验证身份、租户、域、治理等级与 Owner 绑定判定；
 *   审批请求体只有 `decision`、`reason` 与 `expected_revision`，不带任何身份、租户、日期或状态字段。
 * - 401 → `unauthenticated`，403 → `forbidden`（已知身份但无该动作权限），404 → `not_found`
 *   （不可读资源按不存在处理），409 → `conflict`（状态版本冲突），422 → `invalid_input`。
 *
 * 状态与版本
 * - 状态取规格的英文枚举；治理等级 L1–L3 与评估层级 L1–L4 是两套独立取值，各自校验。
 * - 审批提交必须带 `expected_revision`；冲突时由调用方刷新详情并让用户决定后续操作。
 * - `Idempotency-Key` 由调用方按"一次操作"生成并原样重放：同一次操作的重试复用同一键，
 *   新的操作换新键。本模块不缓存、不去重，重放安全由服务端保证。
 *
 * 失败行为
 * - 载荷违反契约（枚举取值未知、`revision` 不是整数、必填字段缺失或类型不符）按 `invalid` 处理，
 *   不静默补齐。
 * - 契约未规定取值的字段（`metrics`、`expected_improvements`，以及 `patch` 操作的强类型扩展字段）
 *   只要求存在且形状合法，按可展示的行解析：既不猜测语义，也不拒绝后端的合法扩展。
 */

import { describeError, isRecord, readErrorDetail, type JsonRecord } from './http';

export type GovernanceState =
  | 'DETECTED'
  | 'EVIDENCE_COLLECTED'
  | 'GAP_ANALYZED'
  | 'PATCH_PROPOSED'
  | 'VALIDATED'
  | 'IMPACT_ANALYZED'
  | 'GATED'
  | 'PENDING_APPROVAL'
  | 'PUBLISHED'
  | 'REJECTED'
  | 'INCOMPLETE'
  | 'ROLLED_BACK';

export type GovernanceTier = 'L1' | 'L2' | 'L3';

export type EvaluationLevel = 'L1' | 'L2' | 'L3' | 'L4';

export type DecisionAction = 'approve' | 'reject';

export type IssueSummary = {
  id: string;
  title: string;
  domain: string;
  source: string;
  state: GovernanceState;
  governance_tier: GovernanceTier;
  updated_at: string;
  revision: number;
};

export type Transition = {
  state: GovernanceState;
  at: string;
  actor: string | null;
  reason: string | null;
};

export type PatchOperation = { op: string; summary: string; attributes: JsonRecord };

export type Evidence = { id: string; title: string; description: string };

export type Impact = { id: string; kind: string; label: string };

export type FieldRow = { label: string; value: string };

export type EvaluationLayer = {
  level: EvaluationLevel;
  name: string;
  passed: boolean;
  metrics: FieldRow[];
  summary: string;
};

export type Prediction = { label: string; fields: FieldRow[] };

export type Approval = {
  decision: string;
  actor: string;
  at: string;
  reason: string | null;
};

export type Candidate = {
  id: string;
  base_version: string;
  version: string;
  patch: PatchOperation[];
  evidence: Evidence[];
  impact: Impact[];
  evaluation: EvaluationLayer[];
  expected_improvements: Prediction[];
  approval: Approval | null;
};

export type IssueDetail = IssueSummary & {
  reason: string;
  transitions: Transition[];
  allowed_actions: DecisionAction[];
  candidate: Candidate | null;
};

export type GovernanceFailureKind =
  | 'unauthenticated'
  | 'forbidden'
  | 'not_found'
  | 'conflict'
  | 'invalid_input'
  | 'invalid'
  | 'unavailable';

export class GovernanceError extends Error {
  readonly kind: GovernanceFailureKind;

  constructor(kind: GovernanceFailureKind, message: string) {
    super(message);
    this.name = 'GovernanceError';
    this.kind = kind;
  }
}

export type DecisionInput = {
  issueId: string;
  decision: DecisionAction;
  reason: string;
  expectedRevision: number;
  idempotencyKey: string;
};

export type GovernanceSession = {
  listIssues(signal?: AbortSignal): Promise<IssueSummary[]>;
  readIssue(issueId: string, signal?: AbortSignal): Promise<IssueDetail>;
  submitDecision(input: DecisionInput, signal?: AbortSignal): Promise<IssueDetail>;
};

const STATES: GovernanceState[] = [
  'DETECTED',
  'EVIDENCE_COLLECTED',
  'GAP_ANALYZED',
  'PATCH_PROPOSED',
  'VALIDATED',
  'IMPACT_ANALYZED',
  'GATED',
  'PENDING_APPROVAL',
  'PUBLISHED',
  'REJECTED',
  'INCOMPLETE',
  'ROLLED_BACK',
];
const TIERS: GovernanceTier[] = ['L1', 'L2', 'L3'];
const LEVELS: EvaluationLevel[] = ['L1', 'L2', 'L3', 'L4'];
const ACTIONS: DecisionAction[] = ['approve', 'reject'];
const PATCH_COMMON_KEYS = new Set(['op', 'summary']);
const LABEL_KEYS = ['name', 'label', 'metric', 'title', 'id'];

function invalid(message: string): GovernanceError {
  return new GovernanceError('invalid', message);
}

function asRecord(value: unknown, context: string): JsonRecord {
  if (!isRecord(value)) throw invalid(`${context} 不是 JSON 对象`);
  return value;
}

function readString(source: JsonRecord, key: string, context: string): string {
  const value = source[key];
  if (typeof value !== 'string') throw invalid(`${context}.${key} 缺失或不是字符串`);
  return value;
}

function readNullableString(source: JsonRecord, key: string, context: string): string | null {
  const value = source[key];
  if (value === null || value === undefined) return null;
  if (typeof value !== 'string') throw invalid(`${context}.${key} 不是字符串或 null`);
  return value;
}

function readBoolean(source: JsonRecord, key: string, context: string): boolean {
  const value = source[key];
  if (typeof value !== 'boolean') throw invalid(`${context}.${key} 缺失或不是布尔值`);
  return value;
}

function readInteger(source: JsonRecord, key: string, context: string): number {
  const value = source[key];
  if (typeof value !== 'number' || !Number.isInteger(value)) {
    throw invalid(`${context}.${key} 缺失或不是整数`);
  }
  return value;
}

function readArray(source: JsonRecord, key: string, context: string): unknown[] {
  const value = source[key];
  if (!Array.isArray(value)) throw invalid(`${context}.${key} 缺失或不是数组`);
  return value;
}

function readEnum<T extends string>(
  source: JsonRecord,
  key: string,
  context: string,
  allowed: T[],
): T {
  const value = readString(source, key, context);
  if (!allowed.includes(value as T)) throw invalid(`${context}.${key} 取值无效：${value}`);
  return value as T;
}

function parseJson(text: string, context: string): unknown {
  try {
    return JSON.parse(text);
  } catch {
    throw invalid(`${context} 不是合法 JSON`);
  }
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

function labelKeyOf(source: JsonRecord): string | null {
  return LABEL_KEYS.find((key) => typeof source[key] === 'string') ?? null;
}

function rowsFromRecord(source: JsonRecord, skip: string | null): FieldRow[] {
  return Object.entries(source)
    .filter(([key]) => key !== skip)
    .map(([key, value]) => ({ label: key, value: formatValue(value) }));
}

/** 契约未规定取值的对象或数组：按"标签 + 取值行"归一，只要求形状合法。 */
function parseFieldRows(value: unknown, context: string): FieldRow[] {
  if (value === null || value === undefined) return [];
  if (Array.isArray(value)) {
    return value.map((item, index) => {
      const itemContext = `${context}[${index}]`;
      if (!isRecord(item)) return { label: itemContext, value: formatValue(item) };
      const labelKey = labelKeyOf(item);
      const rows = rowsFromRecord(item, labelKey);
      const value = rows.length === 1 && rows[0].label === 'value' ? rows[0].value : rows.map((row) => `${row.label}=${row.value}`).join('；');
      return { label: labelKey ? String(item[labelKey]) : itemContext, value };
    });
  }
  if (isRecord(value)) return rowsFromRecord(value, null);
  throw invalid(`${context} 不是对象、数组或 null`);
}

function parsePrediction(value: unknown, context: string): Prediction {
  if (!isRecord(value)) return { label: formatValue(value), fields: [] };
  const labelKey = labelKeyOf(value);
  return {
    label: labelKey ? String(value[labelKey]) : context,
    fields: rowsFromRecord(value, labelKey),
  };
}

function parseSummary(value: unknown, context: string): IssueSummary {
  const source = asRecord(value, context);
  return {
    id: readString(source, 'id', context),
    title: readString(source, 'title', context),
    domain: readString(source, 'domain', context),
    source: readString(source, 'source', context),
    state: readEnum(source, 'state', context, STATES),
    governance_tier: readEnum(source, 'governance_tier', context, TIERS),
    updated_at: readString(source, 'updated_at', context),
    revision: readInteger(source, 'revision', context),
  };
}

function parseTransition(value: unknown, context: string): Transition {
  const source = asRecord(value, context);
  return {
    state: readEnum(source, 'state', context, STATES),
    at: readString(source, 'at', context),
    actor: readNullableString(source, 'actor', context),
    reason: readNullableString(source, 'reason', context),
  };
}

function parsePatchOperation(value: unknown, context: string): PatchOperation {
  const source = asRecord(value, context);
  const attributes: JsonRecord = {};
  for (const [key, item] of Object.entries(source)) {
    if (!PATCH_COMMON_KEYS.has(key)) attributes[key] = item;
  }
  return {
    op: readString(source, 'op', context),
    summary: readString(source, 'summary', context),
    attributes,
  };
}

function parseEvidence(value: unknown, context: string): Evidence {
  const source = asRecord(value, context);
  return {
    id: readString(source, 'id', context),
    title: readString(source, 'title', context),
    description: readString(source, 'description', context),
  };
}

function parseImpact(value: unknown, context: string): Impact {
  const source = asRecord(value, context);
  return {
    id: readString(source, 'id', context),
    kind: readString(source, 'kind', context),
    label: readString(source, 'label', context),
  };
}

function parseEvaluationLayer(value: unknown, context: string): EvaluationLayer {
  const source = asRecord(value, context);
  if (!('metrics' in source)) throw invalid(`${context}.metrics 缺失`);
  return {
    level: readEnum(source, 'level', context, LEVELS),
    name: readString(source, 'name', context),
    passed: readBoolean(source, 'passed', context),
    metrics: parseFieldRows(source.metrics, `${context}.metrics`),
    summary: readString(source, 'summary', context),
  };
}

function parseApproval(value: unknown, context: string): Approval {
  const source = asRecord(value, context);
  return {
    decision: readString(source, 'decision', context),
    actor: readString(source, 'actor', context),
    at: readString(source, 'at', context),
    reason: readNullableString(source, 'reason', context),
  };
}

function parseCandidate(value: unknown, context: string): Candidate {
  const source = asRecord(value, context);
  return {
    id: readString(source, 'id', context),
    base_version: readString(source, 'base_version', context),
    version: readString(source, 'version', context),
    patch: readArray(source, 'patch', context).map((item, index) =>
      parsePatchOperation(item, `${context}.patch[${index}]`),
    ),
    evidence: readArray(source, 'evidence', context).map((item, index) =>
      parseEvidence(item, `${context}.evidence[${index}]`),
    ),
    impact: readArray(source, 'impact', context).map((item, index) =>
      parseImpact(item, `${context}.impact[${index}]`),
    ),
    evaluation: readArray(source, 'evaluation', context).map((item, index) =>
      parseEvaluationLayer(item, `${context}.evaluation[${index}]`),
    ),
    expected_improvements: readArray(source, 'expected_improvements', context).map((item, index) =>
      parsePrediction(item, `${context}.expected_improvements[${index}]`),
    ),
    approval:
      source.approval === null || source.approval === undefined
        ? null
        : parseApproval(source.approval, `${context}.approval`),
  };
}

function parseDetail(value: unknown, context = 'IssueDetail'): IssueDetail {
  const source = asRecord(value, context);
  return {
    ...parseSummary(source, context),
    reason: readString(source, 'reason', context),
    transitions: readArray(source, 'transitions', context).map((item, index) =>
      parseTransition(item, `${context}.transitions[${index}]`),
    ),
    allowed_actions: readArray(source, 'allowed_actions', context).map((item, index) => {
      const action = item;
      if (typeof action !== 'string' || !ACTIONS.includes(action as DecisionAction)) {
        throw invalid(`${context}.allowed_actions[${index}] 取值无效：${formatValue(action)}`);
      }
      return action as DecisionAction;
    }),
    candidate:
      source.candidate === null || source.candidate === undefined
        ? null
        : parseCandidate(source.candidate, `${context}.candidate`),
  };
}

async function failureFrom(response: Response): Promise<GovernanceError> {
  const detail = await readErrorDetail(response);
  const suffix = detail ? `（${detail}）` : '';
  if (response.status === 401) {
    return new GovernanceError('unauthenticated', `治理接口拒绝访问：凭据缺失或无效${suffix}`);
  }
  if (response.status === 403) {
    return new GovernanceError('forbidden', `当前身份没有该操作权限${suffix}`);
  }
  if (response.status === 404) {
    return new GovernanceError('not_found', `工单不存在或当前身份不可读${suffix}`);
  }
  if (response.status === 409) {
    return new GovernanceError('conflict', `工单状态版本已变化，提交被拒绝${suffix}`);
  }
  if (response.status === 422) {
    return new GovernanceError('invalid_input', `审批输入无效${suffix}`);
  }
  return new GovernanceError('unavailable', `请求失败（HTTP ${response.status}）${suffix}`);
}

/**
 * 凭据为空时表示匿名访问：不带 `Authorization`，由服务端返回 401。
 */
export function openGovernanceSession(credential: string): GovernanceSession {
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
      return await fetch(path, {
        method: init.method ?? 'GET',
        headers,
        body: init.body,
        signal,
      });
    } catch (cause) {
      if (signal?.aborted) throw cause;
      throw new GovernanceError('unavailable', `无法连接治理接口：${describeError(cause)}`);
    }
  }

  async function readJson(
    path: string,
    init: { method?: string; body?: string; idempotencyKey?: string } = {},
    signal?: AbortSignal,
  ): Promise<unknown> {
    const response = await send(path, init, signal);
    if (!response.ok) throw await failureFrom(response);
    return parseJson(await response.text(), '治理响应');
  }

  return {
    async listIssues(signal) {
      const payload = asRecord(await readJson('/api/governance/issues', {}, signal), 'IssueList');
      return readArray(payload, 'issues', 'IssueList').map((item, index) =>
        parseSummary(item, `IssueSummary[${index}]`),
      );
    },

    async readIssue(issueId, signal) {
      const payload = await readJson(
        `/api/governance/issues/${encodeURIComponent(issueId)}`,
        {},
        signal,
      );
      return parseDetail(payload);
    },

    async submitDecision(input, signal) {
      if (!Number.isInteger(input.expectedRevision)) {
        throw new GovernanceError('invalid_input', 'expected_revision 必须是整数');
      }
      const payload = await readJson(
        `/api/governance/issues/${encodeURIComponent(input.issueId)}/decision`,
        {
          method: 'POST',
          idempotencyKey: input.idempotencyKey,
          body: JSON.stringify({
            decision: input.decision,
            reason: input.reason,
            expected_revision: input.expectedRevision,
          }),
        },
        signal,
      );
      return parseDetail(payload);
    },
  };
}
