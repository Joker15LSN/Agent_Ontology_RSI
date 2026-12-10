/**
 * 工作台与后端之间的唯一接口层。
 *
 * 输入
 * - `fetchDemoQuestions()`：`GET /api/demo/questions`，返回 `{ id, prompt }[]`。
 * - `streamRun(questionId, onFrame, signal?)`：`POST /api/runs`，请求体 `{"question_id": questionId}`，
 *   响应为 `text/event-stream`。
 * - `fetchPersistedTrace(traceId)`：`GET /api/traces/{trace_id}`，返回既有 `Trajectory`。
 * - `fetchDemoTrace()`：`GET /api/demo/trace`，基线演示轨迹。
 *
 * 事件顺序（`streamRun`）
 * 1. `started` 必然先于任何 `text_delta` 与 `semantic_event`，其 `envelope` 为序列化后的 TraceEnvelope。
 * 2. `text_delta`（`{text}`）与 `semantic_event`（`{name, payload}`）可任意交错。
 * 3. 终态恰为 `done`（`{trace_id}`）或 `run_error`（`{message, trace_id?}`）之一；终态之后的帧一律丢弃，
 *    未知事件名同样丢弃，以便后端追加非破坏性帧。
 *
 * 失败行为（`streamRun` 永不抛出，只返回 `RunOutcome`）
 * - 开始前的 4xx：读取 JSON 错误体，`status: 'failed'`，不产生任何帧。
 * - 流中途断开或缺少终态帧：`status: 'failed'`，尽量带上已知的 trace_id。
 * - 帧数据无法解析：`status: 'failed'`，message 指明事件名。
 * - `signal` 中止：`status: 'cancelled'`；若中止前已收到终态帧，则以终态为准。
 */

export type DemoQuestion = { id: string; prompt: string };

export type SemanticEvent = { name: string; payload: Record<string, unknown> };

export type TraceEnvelope = {
  trace_id?: string;
  'enterprise.release_bundle_id'?: string;
  'enterprise.ontology_version'?: string;
  'enterprise.harness_version'?: string;
  'enterprise.model_version'?: string;
  'enterprise.retrieval_index_version'?: string;
  'enterprise.tool_registry_version'?: string;
  'enterprise.data_snapshot'?: string;
  'enterprise.evaluation_version'?: string;
  'enterprise.user_scope_hash'?: string;
};

export type Trajectory = { envelope: TraceEnvelope; events: SemanticEvent[] };

export const VERSION_ANCHORS: { key: keyof TraceEnvelope; label: string }[] = [
  { key: 'trace_id', label: 'Trace ID' },
  { key: 'enterprise.release_bundle_id', label: '发布包' },
  { key: 'enterprise.ontology_version', label: '本体版本' },
  { key: 'enterprise.harness_version', label: 'Harness 版本' },
  { key: 'enterprise.model_version', label: '模型版本' },
  { key: 'enterprise.retrieval_index_version', label: '检索索引版本' },
  { key: 'enterprise.tool_registry_version', label: '工具注册版本' },
  { key: 'enterprise.data_snapshot', label: '数据快照' },
  { key: 'enterprise.evaluation_version', label: '评测版本' },
  { key: 'enterprise.user_scope_hash', label: '用户范围哈希' },
];

export type RunFrame =
  | { type: 'started'; envelope: TraceEnvelope }
  | { type: 'text_delta'; text: string }
  | { type: 'semantic_event'; event: SemanticEvent }
  | { type: 'done'; traceId: string }
  | { type: 'run_error'; message: string; traceId?: string };

export type RunOutcome =
  | { status: 'completed'; traceId: string }
  | { status: 'failed'; message: string; traceId?: string }
  | { status: 'cancelled' };

type RawFrame = { event: string; data: string };

const FRAME_SEPARATOR = /\r?\n\r?\n/;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export function describeError(cause: unknown): string {
  return cause instanceof Error ? cause.message : String(cause);
}

function parseBlock(block: string): RawFrame | null {
  let event = 'message';
  const data: string[] = [];
  for (const line of block.split(/\r?\n/)) {
    if (line.startsWith(':')) continue;
    if (line.startsWith('event:')) event = line.slice('event:'.length).trim();
    else if (line.startsWith('data:')) data.push(line.slice('data:'.length).replace(/^ /, ''));
  }
  return data.length > 0 ? { event, data: data.join('\n') } : null;
}

function parsePayload(event: string, data: string): Record<string, unknown> {
  let parsed: unknown;
  try {
    parsed = JSON.parse(data);
  } catch {
    throw new Error(`无法解析 ${event} 帧`);
  }
  if (!isRecord(parsed)) throw new Error(`${event} 帧不是 JSON 对象`);
  return parsed;
}

function interpret(raw: RawFrame): RunFrame | null {
  switch (raw.event) {
    case 'started': {
      const payload = parsePayload(raw.event, raw.data);
      if (!isRecord(payload.envelope)) throw new Error('started 帧缺少 envelope');
      return { type: 'started', envelope: payload.envelope as TraceEnvelope };
    }
    case 'text_delta': {
      const payload = parsePayload(raw.event, raw.data);
      return { type: 'text_delta', text: typeof payload.text === 'string' ? payload.text : '' };
    }
    case 'semantic_event': {
      const payload = parsePayload(raw.event, raw.data);
      if (typeof payload.name !== 'string' || !isRecord(payload.payload)) {
        throw new Error('semantic_event 帧缺少 name 或 payload');
      }
      return { type: 'semantic_event', event: { name: payload.name, payload: payload.payload } };
    }
    case 'done': {
      const payload = parsePayload(raw.event, raw.data);
      return { type: 'done', traceId: typeof payload.trace_id === 'string' ? payload.trace_id : '' };
    }
    case 'run_error': {
      const payload = parsePayload(raw.event, raw.data);
      return {
        type: 'run_error',
        message: typeof payload.message === 'string' ? payload.message : '运行失败',
        traceId: typeof payload.trace_id === 'string' ? payload.trace_id : undefined,
      };
    }
    default:
      return null;
  }
}

async function readFrames(
  body: ReadableStream<Uint8Array>,
  onFrame: (frame: RawFrame) => void,
  stop: () => boolean,
): Promise<void> {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  let buffer = '';
  try {
    while (!stop()) {
      const { done, value } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      let separator: RegExpExecArray | null;
      while (!stop() && (separator = FRAME_SEPARATOR.exec(buffer))) {
        const block = buffer.slice(0, separator.index);
        buffer = buffer.slice(separator.index + separator[0].length);
        const frame = parseBlock(block);
        if (frame) onFrame(frame);
      }
    }
    const rest = buffer + decoder.decode();
    if (!stop() && rest.trim()) {
      const frame = parseBlock(rest);
      if (frame) onFrame(frame);
    }
  } finally {
    void reader.cancel().catch(() => undefined);
  }
}

async function readErrorMessage(response: Response): Promise<string> {
  const prefix = `请求失败（HTTP ${response.status}）`;
  let text: string;
  try {
    text = await response.text();
  } catch {
    return prefix;
  }
  if (!text) return prefix;
  try {
    const parsed: unknown = JSON.parse(text);
    if (isRecord(parsed)) {
      const detail = typeof parsed.detail === 'string' ? parsed.detail : parsed.message;
      if (typeof detail === 'string' && detail) return `${prefix}：${detail}`;
    }
  } catch {
    // 非 JSON 错误体按原文展示。
  }
  return `${prefix}：${text}`;
}

export async function streamRun(
  questionId: string,
  onFrame: (frame: RunFrame) => void,
  signal?: AbortSignal,
): Promise<RunOutcome> {
  let response: Response;
  try {
    response = await fetch('/api/runs', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Accept: 'text/event-stream' },
      body: JSON.stringify({ question_id: questionId }),
      signal,
    });
  } catch (cause) {
    return signal?.aborted
      ? { status: 'cancelled' }
      : { status: 'failed', message: `无法连接运行接口：${describeError(cause)}` };
  }

  if (!response.ok) return { status: 'failed', message: await readErrorMessage(response) };
  if (!response.body) return { status: 'failed', message: '响应未包含事件流' };

  let terminal: RunOutcome | null = null;
  let traceId = '';
  const settled = () => terminal;
  const handle = (raw: RawFrame) => {
    const frame = interpret(raw);
    if (!frame || terminal) return;
    if (frame.type === 'started' && frame.envelope.trace_id) traceId = frame.envelope.trace_id;
    if (frame.type === 'done' && frame.traceId) traceId = frame.traceId;
    onFrame(frame);
    if (frame.type === 'done') {
      terminal = { status: 'completed', traceId };
    } else if (frame.type === 'run_error') {
      terminal = { status: 'failed', message: frame.message, traceId: frame.traceId ?? traceId };
    }
  };

  try {
    await readFrames(response.body, handle, () => terminal !== null);
  } catch (cause) {
    const outcome = settled();
    if (outcome) return outcome;
    if (signal?.aborted) return { status: 'cancelled' };
    return { status: 'failed', message: describeError(cause), traceId: traceId || undefined };
  }

  const outcome = settled();
  if (outcome) return outcome;
  if (signal?.aborted) return { status: 'cancelled' };
  return { status: 'failed', message: '事件流在终态帧之前结束', traceId: traceId || undefined };
}

function isDemoQuestion(value: unknown): value is DemoQuestion {
  return isRecord(value) && typeof value.id === 'string' && typeof value.prompt === 'string';
}

function isSemanticEvent(value: unknown): value is SemanticEvent {
  return isRecord(value) && typeof value.name === 'string' && isRecord(value.payload);
}

export async function fetchDemoQuestions(signal?: AbortSignal): Promise<DemoQuestion[]> {
  const response = await fetch('/api/demo/questions', { signal });
  if (!response.ok) throw new Error(`读取 Demo 问题失败（HTTP ${response.status}）`);
  const payload: unknown = await response.json();
  if (!Array.isArray(payload)) throw new Error('Demo 问题格式无效');
  return payload.filter(isDemoQuestion);
}

async function requestTrajectory(url: string, notFound: string, signal?: AbortSignal): Promise<Trajectory> {
  const response = await fetch(url, { signal });
  if (response.status === 404) throw new Error(notFound);
  if (!response.ok) throw new Error(`读取轨迹失败（HTTP ${response.status}）`);
  const payload: unknown = await response.json();
  if (!isRecord(payload) || !isRecord(payload.envelope) || !Array.isArray(payload.events)) {
    throw new Error('轨迹格式无效');
  }
  return {
    envelope: payload.envelope as TraceEnvelope,
    events: payload.events.filter(isSemanticEvent),
  };
}

export function fetchPersistedTrace(traceId: string, signal?: AbortSignal): Promise<Trajectory> {
  return requestTrajectory(
    `/api/traces/${encodeURIComponent(traceId)}`,
    `未找到 trace_id 为 ${traceId} 的轨迹`,
    signal,
  );
}

export function fetchDemoTrace(signal?: AbortSignal): Promise<Trajectory> {
  return requestTrajectory('/api/demo/trace', '演示轨迹不存在', signal);
}
