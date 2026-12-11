/**
 * 授权经验浏览与同源后端之间的唯一接口层（迭代 5）。
 *
 * 身份与权限
 * - 三个入口（列表、详情、证据轨迹回放）都带 `Authorization: Bearer <Demo 凭据>`；凭据由调用方传入，
 *   只存在于当前页面会话，本模块不写持久化存储、URL 或静态资源。
 * - 客户端只发送查询过滤（`stage`、`limit`）；租户、身份、业务域与受限数据范围一律由服务端判定，
 *   请求里不带任何身份、租户、域或 scope 字段。
 * - 401 → `unauthenticated`（凭据缺失或无效），403 → `forbidden`（身份没有经验入口），
 *   404 → `not_found`（经验不存在或超出当前身份作用域），422 → `invalid_input`（过滤参数无效）。
 *
 * 载荷
 * - `ExperienceSummary` 的七个字段全部必填且类型固定，违反契约按 `invalid` 处理，不静默补齐。
 * - `evidence[].trace_id` 只在服务端授权时给出；缺失或 `null` 一律按未授权处理，页面不推断可读性。
 * - `metrics`（键值映射）与 `promotion`（可空）取值未由契约规定，只要求形状合法并按可展示的行解析。
 *
 * 失败行为
 * - 连接失败归入 `unavailable`；中止请求原样抛出，由调用方按序号丢弃迟到响应。
 * - `readTrace` 沿用同一份 Bearer 回放证据轨迹：`401` 表示凭据缺失或无效，`404` 表示轨迹不存在或当前身份无权读取。
 */

import { fetchPersistedTrace, type Trajectory } from './api';
import { describeError, isRecord, readErrorDetail, type JsonRecord } from './http';

export type ExperienceStage = 'episode' | 'pattern' | 'verified';

export const EXPERIENCE_STAGES: ExperienceStage[] = ['episode', 'pattern', 'verified'];

export type FieldRow = { label: string; value: string };

export type ExperienceSummary = {
  id: string;
  stage: ExperienceStage;
  title: string;
  summary: string;
  domains: string[];
  scope: string;
  updated_at: string;
};

export type ExperienceEvidence = { id: string; label: string; trace_id: string | null };

export type ExperienceDetail = ExperienceSummary & {
  evidence: ExperienceEvidence[];
  metrics: FieldRow[];
  promotion: FieldRow[] | null;
};

export type ExperienceFailureKind =
  | 'unauthenticated'
  | 'forbidden'
  | 'not_found'
  | 'invalid_input'
  | 'invalid'
  | 'unavailable';

export class ExperienceError extends Error {
  readonly kind: ExperienceFailureKind;

  constructor(kind: ExperienceFailureKind, message: string) {
    super(message);
    this.name = 'ExperienceError';
    this.kind = kind;
  }
}

export type ExperienceQuery = { stage: ExperienceStage; limit: number };

export type ExperienceSession = {
  listEntries(query: ExperienceQuery, signal?: AbortSignal): Promise<ExperienceSummary[]>;
  readEntry(id: string, signal?: AbortSignal): Promise<ExperienceDetail>;
  readTrace(traceId: string, signal?: AbortSignal): Promise<Trajectory>;
};

function invalid(message: string): ExperienceError {
  return new ExperienceError('invalid', message);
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

function readArray(source: JsonRecord, key: string, context: string): unknown[] {
  const value = source[key];
  if (!Array.isArray(value)) throw invalid(`${context}.${key} 缺失或不是数组`);
  return value;
}

function readStrings(source: JsonRecord, key: string, context: string): string[] {
  return readArray(source, key, context).map((item, index) => {
    if (typeof item !== 'string') throw invalid(`${context}.${key}[${index}] 不是字符串`);
    return item;
  });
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

/** 契约未规定取值的对象或数组：按"标签 + 取值"归一，只要求形状合法。 */
function parseRows(value: unknown, context: string): FieldRow[] {
  if (isRecord(value)) {
    return Object.entries(value).map(([key, item]) => ({ label: key, value: formatValue(item) }));
  }
  if (Array.isArray(value)) {
    return value.map((item, index) => {
      const itemContext = `${context}[${index}]`;
      if (!isRecord(item)) return { label: itemContext, value: formatValue(item) };
      const entries = Object.entries(item);
      return {
        label: entries.length > 0 ? entries[0][0] : itemContext,
        value: entries.map(([key, entry]) => `${key}=${formatValue(entry)}`).join('；'),
      };
    });
  }
  throw invalid(`${context} 不是对象或数组`);
}

function parseSummary(value: unknown, context: string): ExperienceSummary {
  const source = asRecord(value, context);
  const stage = readString(source, 'stage', context);
  if (!EXPERIENCE_STAGES.includes(stage as ExperienceStage)) {
    throw invalid(`${context}.stage 取值无效：${stage}`);
  }
  return {
    id: readString(source, 'id', context),
    stage: stage as ExperienceStage,
    title: readString(source, 'title', context),
    summary: readString(source, 'summary', context),
    domains: readStrings(source, 'domains', context),
    scope: readString(source, 'scope', context),
    updated_at: readString(source, 'updated_at', context),
  };
}

function parseEvidence(value: unknown, context: string): ExperienceEvidence {
  const source = asRecord(value, context);
  return {
    id: readString(source, 'id', context),
    label: readString(source, 'label', context),
    trace_id: readNullableString(source, 'trace_id', context),
  };
}

function parseDetail(value: unknown, context = 'ExperienceDetail'): ExperienceDetail {
  const source = asRecord(value, context);
  const metrics = source.metrics;
  if (!isRecord(metrics)) throw invalid(`${context}.metrics 缺失或不是键值映射`);
  return {
    ...parseSummary(source, context),
    evidence: readArray(source, 'evidence', context).map((item, index) =>
      parseEvidence(item, `${context}.evidence[${index}]`),
    ),
    metrics: parseRows(metrics, `${context}.metrics`),
    promotion:
      source.promotion === null || source.promotion === undefined
        ? null
        : parseRows(source.promotion, `${context}.promotion`),
  };
}

async function failureFrom(response: Response): Promise<ExperienceError> {
  const detail = await readErrorDetail(response);
  const suffix = detail ? `（${detail}）` : '';
  if (response.status === 401) {
    return new ExperienceError('unauthenticated', `经验接口拒绝访问：凭据缺失或无效${suffix}`);
  }
  if (response.status === 403) {
    return new ExperienceError('forbidden', `当前身份没有经验浏览入口${suffix}`);
  }
  if (response.status === 404) {
    return new ExperienceError('not_found', `经验不存在或超出当前身份作用域${suffix}`);
  }
  if (response.status === 422) {
    return new ExperienceError('invalid_input', `查询过滤参数无效${suffix}`);
  }
  return new ExperienceError('unavailable', `请求失败（HTTP ${response.status}）${suffix}`);
}

/**
 * 凭据为空时表示匿名访问：不带 `Authorization`，由服务端返回 401。
 */
export function openExperienceSession(credential: string): ExperienceSession {
  const token = credential.trim();
  const authorization: Record<string, string> = token ? { Authorization: `Bearer ${token}` } : {};

  async function readJson(path: string, signal?: AbortSignal): Promise<unknown> {
    let response: Response;
    try {
      response = await fetch(path, { headers: { Accept: 'application/json', ...authorization }, signal });
    } catch (cause) {
      if (signal?.aborted) throw cause;
      throw new ExperienceError('unavailable', `无法连接经验接口：${describeError(cause)}`);
    }
    if (!response.ok) throw await failureFrom(response);
    return parseJson(await response.text(), '经验响应');
  }

  return {
    async listEntries(query, signal) {
      if (!Number.isInteger(query.limit) || query.limit < 1) {
        throw new ExperienceError('invalid_input', 'limit 必须是 1 或更大的整数');
      }
      const payload = asRecord(
        await readJson(
          `/api/experience?stage=${encodeURIComponent(query.stage)}&limit=${query.limit}`,
          signal,
        ),
        'ExperienceList',
      );
      return readArray(payload, 'entries', 'ExperienceList').map((item, index) =>
        parseSummary(item, `ExperienceSummary[${index}]`),
      );
    },

    async readEntry(id, signal) {
      return parseDetail(await readJson(`/api/experience/${encodeURIComponent(id)}`, signal));
    },

    async readTrace(traceId, signal) {
      return fetchPersistedTrace(traceId, signal, token);
    },
  };
}
