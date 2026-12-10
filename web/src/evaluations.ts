/**
 * 评测回放与同源后端之间的唯一接口层（迭代 2）。
 *
 * 身份与权限
 * - 每个入口都带 `Authorization: Bearer <Demo 凭据>`；凭据由调用方传入，只存在于当前页面会话，
 *   本模块不写持久化存储、URL 或静态资源。
 * - 权限判定全部在服务端：请求体只有 `option_id`，不接受自报角色、租户或数据范围。
 * - 401 → `unauthenticated`，403 → `forbidden`，404 → `not_found`。选项由服务端按身份筛选，
 *   集合元数据与报告都不含题干、答案或逐题结果。
 *
 * 状态机
 * - `queued → running → succeeded | failed`，后两者为终态。
 * - `startRun` 返回 202 与首个 `EvaluationRun`；`watchRun` 订阅后尽快给出当前状态，随后推送变更，
 *   收到终态帧即结束。流在终态之前结束（正常收尾或传输中断）返回 `closed`，调用方用 `readRun`
 *   读回最新状态作为补偿。
 *
 * 媒体类型
 * - 只有带 JSON 正文的提交请求声明 `Content-Type: application/json`；读取与事件流请求不带该头，
 *   否则服务端会把正文按字符串拒绝（422）。Authorization 与 Accept 在所有入口保持不变。
 *
 * 版本锚点
 * - `versions`（snapshot／dataset／evaluation／model）与 `seeds` 在启动时由服务端选定，页面只展示。
 *
 * 失败行为
 * - `readOptions`／`startRun`／`listRuns`／`readRun` 抛出 `EvaluationError`，`kind` 区分五类。
 * - `watchRun` 不抛出，只返回 `WatchOutcome`；`signal` 中止为 `cancelled`，中止前已收到终态帧则以终态为准。
 * - 载荷违反契约（`pass_rate` 越界、计数为负、状态名未知等）按 `invalid` 处理，不静默补齐；
 *   `summary` 与 `error` 允许缺省并按 `null` 处理。
 */

import { describeError, isRecord, readErrorDetail, type JsonRecord } from './http';
import { readFrames, type RawFrame } from './sse';

export type EvaluationMode = 'smoke' | 'full';

export type EvaluationOption = {
  id: string;
  label: string;
  mode: EvaluationMode;
  question_count: number;
};

export type EvaluationOptions = {
  identity: { label: string };
  can_start: boolean;
  options: EvaluationOption[];
};

export type EvaluationStatus = 'queued' | 'running' | 'succeeded' | 'failed';

export type EvaluationProgress = { completed: number; total: number };

export type EvaluationVersions = {
  snapshot: string;
  dataset: string;
  evaluation: string;
  model: string;
};

export type FailureCluster = { label: string; count: number };

export type EvaluationMetric = {
  dimension: string;
  label: string;
  value: number | null;
  unit: string;
};

export type EvaluationSummary = {
  pass_rate: number;
  duration_ms: number;
  pass_rate_stddev_pp: number | null;
  failure_clusters: FailureCluster[];
  metrics: EvaluationMetric[];
};

export type EvaluationRun = {
  id: string;
  option_id: string;
  status: EvaluationStatus;
  progress: EvaluationProgress;
  versions: EvaluationVersions;
  seeds: number[];
  summary: EvaluationSummary | null;
  error: string | null;
};

export type EvaluationFailureKind =
  | 'unauthenticated'
  | 'forbidden'
  | 'not_found'
  | 'invalid'
  | 'unavailable';

export class EvaluationError extends Error {
  readonly kind: EvaluationFailureKind;

  constructor(kind: EvaluationFailureKind, message: string) {
    super(message);
    this.name = 'EvaluationError';
    this.kind = kind;
  }
}

export type WatchOutcome =
  | { status: 'terminal'; run: EvaluationRun }
  | { status: 'closed'; last: EvaluationRun | null }
  | { status: 'cancelled' }
  | { status: 'failed'; error: EvaluationError };

export type EvaluationSession = {
  readOptions(signal?: AbortSignal): Promise<EvaluationOptions>;
  startRun(optionId: string, signal?: AbortSignal): Promise<EvaluationRun>;
  listRuns(signal?: AbortSignal): Promise<EvaluationRun[]>;
  readRun(runId: string, signal?: AbortSignal): Promise<EvaluationRun>;
  watchRun(
    runId: string,
    onRun: (run: EvaluationRun) => void,
    signal?: AbortSignal,
  ): Promise<WatchOutcome>;
};

const STATUSES: EvaluationStatus[] = ['queued', 'running', 'succeeded', 'failed'];
const MODES: EvaluationMode[] = ['smoke', 'full'];

export function isTerminal(status: EvaluationStatus): boolean {
  return status === 'succeeded' || status === 'failed';
}

function invalid(message: string): EvaluationError {
  return new EvaluationError('invalid', message);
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

function readNumber(source: JsonRecord, key: string, context: string): number {
  const value = source[key];
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    throw invalid(`${context}.${key} 缺失或不是数值`);
  }
  return value;
}

function readCount(source: JsonRecord, key: string, context: string): number {
  const value = readNumber(source, key, context);
  if (value < 0) throw invalid(`${context}.${key} 不能为负数`);
  return value;
}

function readArray(source: JsonRecord, key: string, context: string): unknown[] {
  const value = source[key];
  if (!Array.isArray(value)) throw invalid(`${context}.${key} 不是数组`);
  return value;
}

function parseJson(data: string, context: string): unknown {
  try {
    return JSON.parse(data);
  } catch {
    throw invalid(`${context} 不是合法 JSON`);
  }
}

function parseOption(value: unknown, context: string): EvaluationOption {
  const source = asRecord(value, context);
  const mode = readString(source, 'mode', context);
  if (!MODES.includes(mode as EvaluationMode)) throw invalid(`${context}.mode 取值无效：${mode}`);
  return {
    id: readString(source, 'id', context),
    label: readString(source, 'label', context),
    mode: mode as EvaluationMode,
    question_count: readCount(source, 'question_count', context),
  };
}

function parseOptions(value: unknown): EvaluationOptions {
  const context = 'EvaluationOptions';
  const source = asRecord(value, context);
  const identity = asRecord(source.identity, `${context}.identity`);
  const canStart = source.can_start;
  if (typeof canStart !== 'boolean') throw invalid(`${context}.can_start 缺失或不是布尔值`);
  return {
    identity: { label: readString(identity, 'label', `${context}.identity`) },
    can_start: canStart,
    options: readArray(source, 'options', context).map((item, index) =>
      parseOption(item, `${context}.options[${index}]`),
    ),
  };
}

function parseSummary(value: unknown, context: string): EvaluationSummary {
  const source = asRecord(value, context);
  const passRate = readNumber(source, 'pass_rate', context);
  if (passRate < 0 || passRate > 1) throw invalid(`${context}.pass_rate 超出 0..1`);
  const stddev = source.pass_rate_stddev_pp;
  if (stddev !== null && stddev !== undefined && (typeof stddev !== 'number' || !Number.isFinite(stddev))) {
    throw invalid(`${context}.pass_rate_stddev_pp 不是数值或 null`);
  }
  return {
    pass_rate: passRate,
    duration_ms: readCount(source, 'duration_ms', context),
    pass_rate_stddev_pp: typeof stddev === 'number' ? stddev : null,
    failure_clusters: readArray(source, 'failure_clusters', context).map((item, index) => {
      const cluster = asRecord(item, `${context}.failure_clusters[${index}]`);
      return {
        label: readString(cluster, 'label', `${context}.failure_clusters[${index}]`),
        count: readCount(cluster, 'count', `${context}.failure_clusters[${index}]`),
      };
    }),
    metrics: readArray(source, 'metrics', context).map((item, index) => {
      const metricContext = `${context}.metrics[${index}]`;
      const metric = asRecord(item, metricContext);
      const value = metric.value;
      if (value !== null && value !== undefined && (typeof value !== 'number' || !Number.isFinite(value))) {
        throw invalid(`${metricContext}.value 不是数值或 null`);
      }
      return {
        dimension: readString(metric, 'dimension', metricContext),
        label: readString(metric, 'label', metricContext),
        value: typeof value === 'number' ? value : null,
        unit: readString(metric, 'unit', metricContext),
      };
    }),
  };
}

function parseRun(value: unknown, context = 'EvaluationRun'): EvaluationRun {
  const source = asRecord(value, context);
  const status = readString(source, 'status', context);
  if (!STATUSES.includes(status as EvaluationStatus)) {
    throw invalid(`${context}.status 取值无效：${status}`);
  }
  const progress = asRecord(source.progress, `${context}.progress`);
  const versions = asRecord(source.versions, `${context}.versions`);
  const seeds = readArray(source, 'seeds', context).map((seed, index) => {
    if (typeof seed !== 'number' || !Number.isFinite(seed)) {
      throw invalid(`${context}.seeds[${index}] 不是数值`);
    }
    return seed;
  });
  const error = source.error;
  if (error !== null && error !== undefined && typeof error !== 'string') {
    throw invalid(`${context}.error 不是字符串或 null`);
  }
  return {
    id: readString(source, 'id', context),
    option_id: readString(source, 'option_id', context),
    status: status as EvaluationStatus,
    progress: {
      completed: readCount(progress, 'completed', `${context}.progress`),
      total: readCount(progress, 'total', `${context}.progress`),
    },
    versions: {
      snapshot: readString(versions, 'snapshot', `${context}.versions`),
      dataset: readString(versions, 'dataset', `${context}.versions`),
      evaluation: readString(versions, 'evaluation', `${context}.versions`),
      model: readString(versions, 'model', `${context}.versions`),
    },
    seeds,
    summary: source.summary === null || source.summary === undefined
      ? null
      : parseSummary(source.summary, `${context}.summary`),
    error: typeof error === 'string' ? error : null,
  };
}

function toEvaluationError(cause: unknown, fallback?: string): EvaluationError {
  if (cause instanceof EvaluationError) return cause;
  return new EvaluationError('unavailable', fallback ?? describeError(cause));
}

async function failureFrom(response: Response): Promise<EvaluationError> {
  const detail = await readErrorDetail(response);
  const suffix = detail ? `（${detail}）` : '';
  if (response.status === 401) {
    return new EvaluationError('unauthenticated', `评测接口拒绝访问：凭据缺失或无效${suffix}`);
  }
  if (response.status === 403) {
    return new EvaluationError('forbidden', `当前身份没有该操作权限${suffix}`);
  }
  if (response.status === 404) {
    return new EvaluationError('not_found', `未找到该评测资源${suffix}`);
  }
  return new EvaluationError('unavailable', `请求失败（HTTP ${response.status}）${suffix}`);
}

/**
 * 凭据为空时表示匿名访问：不带 `Authorization`，由服务端返回 401。
 */
export function openEvaluationSession(credential: string): EvaluationSession {
  const token = credential.trim();
  const authorization: Record<string, string> = token ? { Authorization: `Bearer ${token}` } : {};

  async function send(
    path: string,
    init: { method?: string; body?: string; accept: string },
    signal?: AbortSignal,
  ): Promise<Response> {
    const headers: Record<string, string> = { Accept: init.accept, ...authorization };
    if (init.body !== undefined) headers['Content-Type'] = 'application/json';
    try {
      return await fetch(path, {
        method: init.method ?? 'GET',
        headers,
        body: init.body,
        signal,
      });
    } catch (cause) {
      if (signal?.aborted) throw cause;
      throw new EvaluationError('unavailable', `无法连接评测接口：${describeError(cause)}`);
    }
  }

  async function readJson(
    path: string,
    init: { method?: string; body?: string } = {},
    signal?: AbortSignal,
  ): Promise<unknown> {
    const response = await send(
      path,
      {
        method: init.method,
        body: init.body,
        accept: 'application/json',
      },
      signal,
    );
    if (!response.ok) throw await failureFrom(response);
    const text = await response.text();
    return parseJson(text, '评测响应');
  }

  return {
    async readOptions(signal) {
      return parseOptions(await readJson('/api/evaluations/options', {}, signal));
    },

    async startRun(optionId, signal) {
      const payload = await readJson(
        '/api/evaluations/runs',
        { method: 'POST', body: JSON.stringify({ option_id: optionId }) },
        signal,
      );
      return parseRun(payload);
    },

    async listRuns(signal) {
      const payload = await readJson('/api/evaluations/runs', {}, signal);
      if (!Array.isArray(payload)) throw invalid('EvaluationRun 列表不是数组');
      return payload.map((item, index) => parseRun(item, `EvaluationRun[${index}]`));
    },

    async readRun(runId, signal) {
      const payload = await readJson(`/api/evaluations/runs/${encodeURIComponent(runId)}`, {}, signal);
      return parseRun(payload);
    },

    async watchRun(runId, onRun, signal) {
      let response: Response;
      try {
        response = await send(
          `/api/evaluations/runs/${encodeURIComponent(runId)}/events`,
          { accept: 'text/event-stream' },
          signal,
        );
      } catch (cause) {
        if (signal?.aborted) return { status: 'cancelled' };
        return { status: 'failed', error: toEvaluationError(cause) };
      }
      if (!response.ok) return { status: 'failed', error: await failureFrom(response) };
      if (!response.body) {
        return { status: 'failed', error: invalid('评测事件流响应没有正文') };
      }

      let last: EvaluationRun | null = null;
      let terminalRun: EvaluationRun | null = null;
      let frameError: EvaluationError | null = null;
      const handle = (raw: RawFrame) => {
        if (terminalRun || frameError) return;
        if (raw.event !== 'run') return;
        let run: EvaluationRun;
        try {
          run = parseRun(parseJson(raw.data, 'run 帧'), 'run 帧');
        } catch (cause) {
          frameError = toEvaluationError(cause, 'run 帧无法解析');
          return;
        }
        last = run;
        onRun(run);
        if (isTerminal(run.status)) terminalRun = run;
      };

      try {
        await readFrames(response.body, handle, () => terminalRun !== null || frameError !== null);
      } catch {
        const error: EvaluationError | null = frameError;
        if (error) return { status: 'failed', error };
        const settled: EvaluationRun | null = terminalRun;
        if (settled) return { status: 'terminal', run: settled };
        if (signal?.aborted) return { status: 'cancelled' };
        // 传输中断与流提前收尾同样交给调用方读回最新状态。
        return { status: 'closed', last };
      }

      const error: EvaluationError | null = frameError;
      if (error) return { status: 'failed', error };
      const settled: EvaluationRun | null = terminalRun;
      if (settled) return { status: 'terminal', run: settled };
      if (signal?.aborted) return { status: 'cancelled' };
      return { status: 'closed', last };
    },
  };
}
