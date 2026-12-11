/**
 * 优化候选与同源后端之间的唯一接口层（迭代 6）。
 *
 * 身份与权限
 * - 两个入口（列表、详情）都带 `Authorization: Bearer <Demo 凭据>`；凭据由调用方传入，只存在于当前页面会话，
 *   本模块不写持久化存储、URL 或静态资源。
 * - 可见候选、指标与门控条目都由服务端按已验证身份判定；请求里不带任何身份、租户、域或 scope 字段。
 *   浏览器不读取盲测题干、标签或答案——本模块只解析服务端给出的结构化指标与门控条目。
 * - 401 → `unauthenticated`（凭据缺失或无效），403 → `forbidden`（身份没有该入口），
 *   404 → `not_found`（候选不存在或不可见），409 → `conflict`，422 → `invalid_input`。
 *
 * 载荷
 * - 基础字段 `id`／`title`／`domains`／`status` 必填且类型固定，违反契约按 `invalid` 处理，不静默补齐。
 * - `gates[]` 至少含 `id`、`tier`、`status`、`reason`：`id`／`tier`／`status` 严格读取，`reason` 允许为空并原样
 *   交给页面显示"服务端未给出理由"。
 * - `prediction`／`actual` 沿用结构化指标（`{label|metric|id, value: number|null, unit, status}`），既接受指标数组，
 *   也接受带 `metrics` 数组的对象；未运行或无权限的指标保持空值并带状态，页面据此显示空值而不是通过。
 * - `pareto`、`first_divergence`（或 `divergence`）与指标里的其余字段取值未由契约规定，按可展示的条目与行解析。
 * - `report_ids` 与 `release_bundle_id` 允许缺省或为空，分别表示"尚无报告"与"未绑定发布包"，页面不推断结论。
 */

import { describeError, readErrorDetail } from './http';
import {
  asRecord,
  ContractError,
  parseEntries,
  parseJson,
  readArray,
  readNullableString,
  readOptionalArray,
  readOptionalStrings,
  readString,
  readStrings,
  rowsOf,
  type Entry,
  type FieldRow,
} from './records';

export type { Entry, FieldRow };

export type MetricEntry = {
  key: string;
  label: string;
  value: number | null;
  unit: string;
  status: string | null;
  rows: FieldRow[];
};

export type MetricSet = { metrics: MetricEntry[]; status: string | null; rows: FieldRow[] };

export type GateEntry = {
  id: string;
  tier: string;
  status: string;
  reason: string | null;
  rows: FieldRow[];
};

export type CandidateSummary = {
  id: string;
  title: string;
  domains: string[];
  status: string;
};

export type CandidateDetail = CandidateSummary & {
  pareto: Entry[];
  divergence: Entry[];
  prediction: MetricSet;
  actual: MetricSet;
  gates: GateEntry[];
  report_ids: string[];
  release_bundle_id: string | null;
};

export type EvolutionFailureKind =
  | 'unauthenticated'
  | 'forbidden'
  | 'not_found'
  | 'conflict'
  | 'invalid_input'
  | 'invalid'
  | 'unavailable';

export class EvolutionError extends Error {
  readonly kind: EvolutionFailureKind;

  constructor(kind: EvolutionFailureKind, message: string) {
    super(message);
    this.name = 'EvolutionError';
    this.kind = kind;
  }
}

export type EvolutionSession = {
  listCandidates(signal?: AbortSignal): Promise<CandidateSummary[]>;
  readCandidate(candidateId: string, signal?: AbortSignal): Promise<CandidateDetail>;
};

const METRIC_KEY_KEYS = ['id', 'metric', 'key', 'name', 'label'] as const;
const METRIC_LABEL_KEYS = ['label', 'name', 'metric', 'id', 'key'] as const;
const METRIC_CONSUMED_KEYS = [...METRIC_KEY_KEYS, ...METRIC_LABEL_KEYS, 'value', 'unit', 'status'];

function toEvolutionError(cause: unknown): EvolutionError {
  if (cause instanceof EvolutionError) return cause;
  if (cause instanceof ContractError) return new EvolutionError('invalid', cause.message);
  return new EvolutionError('unavailable', describeError(cause));
}

function firstString(source: Record<string, unknown>, keys: readonly string[]): string | null {
  for (const key of keys) {
    const value = source[key];
    if (typeof value === 'string' && value !== '') return value;
  }
  return null;
}

function parseMetric(value: unknown, context: string): MetricEntry {
  const source = asRecord(value, context);
  const raw = source.value;
  if (raw !== null && raw !== undefined && (typeof raw !== 'number' || !Number.isFinite(raw))) {
    throw new ContractError(`${context}.value 不是数值或 null`);
  }
  const unit = source.unit;
  if (unit !== null && unit !== undefined && typeof unit !== 'string') {
    throw new ContractError(`${context}.unit 不是字符串或 null`);
  }
  const key = firstString(source, METRIC_KEY_KEYS) ?? context;
  return {
    key,
    label: firstString(source, METRIC_LABEL_KEYS) ?? key,
    value: typeof raw === 'number' ? raw : null,
    unit: typeof unit === 'string' ? unit : '',
    status: readNullableString(source, 'status', context),
    rows: rowsOf(source, METRIC_CONSUMED_KEYS),
  };
}

function parseMetricSet(value: unknown, context: string): MetricSet {
  if (value === null || value === undefined) return { metrics: [], status: null, rows: [] };
  if (Array.isArray(value)) {
    return {
      metrics: value.map((item, index) => parseMetric(item, `${context}[${index}]`)),
      status: null,
      rows: [],
    };
  }
  const source = asRecord(value, context);
  const status = readNullableString(source, 'status', context);
  const metrics = source.metrics;
  if (metrics === null || metrics === undefined) {
    return { metrics: [], status, rows: rowsOf(source, ['status']) };
  }
  if (!Array.isArray(metrics)) throw new ContractError(`${context}.metrics 不是数组或 null`);
  return {
    metrics: metrics.map((item, index) => parseMetric(item, `${context}.metrics[${index}]`)),
    status,
    rows: rowsOf(source, ['metrics', 'status']),
  };
}

function parseGate(value: unknown, context: string): GateEntry {
  const source = asRecord(value, context);
  const tier = source.tier;
  if (typeof tier !== 'string' && (typeof tier !== 'number' || !Number.isFinite(tier))) {
    throw new ContractError(`${context}.tier 缺失或不是字符串或数值`);
  }
  return {
    id: readString(source, 'id', context),
    tier: String(tier),
    status: readString(source, 'status', context),
    reason: readNullableString(source, 'reason', context),
    rows: rowsOf(source, ['id', 'tier', 'status', 'reason']),
  };
}

function parseSummary(value: unknown, context: string): CandidateSummary {
  const source = asRecord(value, context);
  return {
    id: readString(source, 'id', context),
    title: readString(source, 'title', context),
    domains: readStrings(source, 'domains', context),
    status: readString(source, 'status', context),
  };
}

function parseDetail(value: unknown, context = 'CandidateDetail'): CandidateDetail {
  const source = asRecord(value, context);
  const divergence = source.first_divergence ?? source.divergence;
  return {
    ...parseSummary(source, context),
    pareto: parseEntries(source.pareto, `${context}.pareto`),
    divergence: parseEntries(divergence, `${context}.first_divergence`, ['label', 'stage', 'step', 'id']),
    prediction: parseMetricSet(source.prediction, `${context}.prediction`),
    actual: parseMetricSet(source.actual, `${context}.actual`),
    gates: readOptionalArray(source, 'gates', context).map((item, index) =>
      parseGate(item, `${context}.gates[${index}]`),
    ),
    report_ids: readOptionalStrings(source, 'report_ids', context),
    release_bundle_id: readNullableString(source, 'release_bundle_id', context),
  };
}

async function failureFrom(response: Response): Promise<EvolutionError> {
  const detail = await readErrorDetail(response);
  const suffix = detail ? `（${detail}）` : '';
  if (response.status === 401) {
    return new EvolutionError('unauthenticated', `优化候选接口拒绝访问：凭据缺失或无效${suffix}`);
  }
  if (response.status === 403) {
    return new EvolutionError('forbidden', `当前身份没有优化候选入口${suffix}`);
  }
  if (response.status === 404) {
    return new EvolutionError('not_found', `候选不存在或当前身份不可见${suffix}`);
  }
  if (response.status === 409) {
    return new EvolutionError('conflict', `候选状态版本已变化，提交被拒绝${suffix}`);
  }
  if (response.status === 422) {
    return new EvolutionError('invalid_input', `优化候选请求参数无效${suffix}`);
  }
  return new EvolutionError('unavailable', `请求失败（HTTP ${response.status}）${suffix}`);
}

/**
 * 凭据为空时表示匿名访问：不带 `Authorization`，由服务端返回 401。
 */
export function openEvolutionSession(credential: string): EvolutionSession {
  const token = credential.trim();
  const authorization: Record<string, string> = token ? { Authorization: `Bearer ${token}` } : {};

  async function readJson(path: string, signal?: AbortSignal): Promise<unknown> {
    let response: Response;
    try {
      response = await fetch(path, { headers: { Accept: 'application/json', ...authorization }, signal });
    } catch (cause) {
      if (signal?.aborted) throw cause;
      throw new EvolutionError('unavailable', `无法连接优化候选接口：${describeError(cause)}`);
    }
    if (!response.ok) throw await failureFrom(response);
    return parseJson(await response.text(), '优化候选响应');
  }

  async function guard<T>(signal: AbortSignal | undefined, run: () => Promise<T>): Promise<T> {
    try {
      return await run();
    } catch (cause) {
      if (signal?.aborted) throw cause;
      throw toEvolutionError(cause);
    }
  }

  return {
    listCandidates(signal) {
      return guard(signal, async () => {
        const payload = asRecord(await readJson('/api/evolution/candidates', signal), 'CandidateList');
        return readArray(payload, 'candidates', 'CandidateList').map((item, index) =>
          parseSummary(item, `CandidateSummary[${index}]`),
        );
      });
    },

    readCandidate(candidateId, signal) {
      return guard(signal, async () =>
        parseDetail(
          await readJson(`/api/evolution/candidates/${encodeURIComponent(candidateId)}`, signal),
        ),
      );
    },
  };
}
