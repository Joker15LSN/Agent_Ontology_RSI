/**
 * 归因与反事实评测与同源后端之间的唯一接口层（迭代 7）。
 *
 * 身份与权限
 * - 四个入口（预置故障、运行列表、触发、报告）都带 `Authorization: Bearer <Demo 凭据>`；凭据由调用方传入，
 *   只存在于当前页面会话，本模块不写持久化存储、URL 或静态资源。
 * - 能否触发、可见哪些预置故障与报告、干预证据引用是否给出，全部由服务端按已验证身份、租户与权限判定。
 *   触发请求体只有 `case_id`：页面不传标准答案、Oracle 指令或门控结果，也不自报身份、租户与业务域。
 * - 401 → `unauthenticated`，403 → `forbidden`，404 → `not_found`（不可见按不存在处理），
 *   409 → `conflict`（幂等键冲突），422 → `invalid_input`。
 *
 * 状态机
 * - `queued → running → completed | failed | blocked`，后三者为终态。服务端状态原样保留，`phaseOf` 只把它归到
 *   五类展示相位；未知取值归 `unknown`——既不当终态也不当通过，调用方据此停止轮询并原样展示该取值。
 *
 * 载荷
 * - `cases[]` 的 `id/title/domains/can_run` 与 `runs[]` 的 `id/case_id/status` 必填且类型固定，违反契约按
 *   `invalid` 处理，不静默补齐。
 * - `diagnosis`／`interventions`／`matrix`／`effects`／`confidence_intervals`／`gate` 是"已生成才有"的字段：
 *   缺省、`null` 或空对象／空数组一律保留为 `null`，由页面显示"服务端尚未生成"，不从任何示意数据推断放行。
 * - 服务端说明优先取 `error`／`reason`／`blocked_reason`；后端只在 `notes` 与 `failures` 里给说明时汇总两者，
 *   不因此误标"服务端未给出说明"。
 * - 契约规定含义的字段在本模块内归一为固定展示结构：矩阵四格的本体／Harness／模型／快照／Dataset／种子／
 *   样本量／通过率，效应与置信区间的 `*_pp`／`low_pp`／`high_pp`，干预的算子／阶段／结果／证据引用，门控的
 *   结论与理由。缺一项即标为缺失并保留空值，不猜测；取值未规定的其余字段按可展示的行原样保留。
 * - 盲测只读服务端投影出的聚合：响应结构里没有题干、标签与答案的落点，本模块也不解析这类字段。
 *
 * 幂等
 * - 触发必须带 `Idempotency-Key`：调用方按"一次操作"生成并原样重放，重放安全由服务端保证；本模块不缓存、
 *   不去重。
 */

import { describeError, isRecord, readErrorDetail, type JsonRecord } from './http';
import {
  asRecord,
  ContractError,
  formatValue,
  parseEntries,
  parseJson,
  readArray,
  readBoolean,
  readNullableString,
  readString,
  readStrings,
  rowsOf,
  type Entry,
  type FieldRow,
} from './records';

export type { Entry, FieldRow };

export type CounterfactualCase = {
  id: string;
  title: string;
  domains: string[];
  can_run: boolean;
};

export type CounterfactualRunSummary = {
  id: string;
  case_id: string;
  status: string;
};

export type RunPhase = 'queued' | 'running' | 'completed' | 'failed' | 'blocked' | 'unknown';

const PHASE_TOKENS: Record<Exclude<RunPhase, 'unknown'>, string[]> = {
  queued: ['queued', 'pending'],
  running: ['running', 'in_progress'],
  completed: ['completed', 'complete', 'succeeded', 'success', 'done'],
  failed: ['failed', 'failure', 'error'],
  blocked: ['blocked', 'halted'],
};

export const PHASE_TEXT: Record<RunPhase, string> = {
  queued: '排队中',
  running: '运行中',
  completed: '已完成',
  failed: '已失败',
  blocked: '已阻断',
  unknown: '未识别状态',
};

export function phaseOf(status: string): RunPhase {
  const token = status.trim().toLowerCase();
  for (const phase of Object.keys(PHASE_TOKENS) as Exclude<RunPhase, 'unknown'>[]) {
    if (PHASE_TOKENS[phase].includes(token)) return phase;
  }
  return 'unknown';
}

export function isPendingPhase(phase: RunPhase): boolean {
  return phase === 'queued' || phase === 'running';
}

/** 矩阵每格必须标明的锚点与得分；顺序即页面表格的行序。 */
export const MATRIX_ANCHOR_FIELDS: { key: AnchorKey; label: string }[] = [
  { key: 'ontology', label: '本体' },
  { key: 'harness', label: 'Harness' },
  { key: 'model', label: '模型' },
  { key: 'snapshot', label: '快照' },
  { key: 'dataset', label: 'Dataset' },
  { key: 'seeds', label: '种子' },
  { key: 'sample_size', label: '样本量' },
  { key: 'pass_rate', label: '通过率' },
];

export type AnchorKey =
  | 'ontology'
  | 'harness'
  | 'model'
  | 'snapshot'
  | 'dataset'
  | 'seeds'
  | 'sample_size'
  | 'pass_rate';

const ANCHOR_ALIASES: Record<AnchorKey, string[]> = {
  ontology: ['ontology', 'ontology_version'],
  harness: ['harness', 'harness_version'],
  model: ['model', 'model_version'],
  snapshot: ['snapshot', 'snapshot_version', 'data_snapshot', 'snapshot_id'],
  dataset: ['dataset', 'dataset_version', 'eval_dataset', 'evaluation_dataset'],
  seeds: ['seeds', 'seed', 'seed_list'],
  sample_size: ['sample_size', 'sample_count', 'samples', 'item_count', 'paired_samples', 'n'],
  pass_rate: ['pass_rate', 'score', 'accuracy'],
};

export type MatrixAnchor = { key: AnchorKey; label: string; text: string; missing: boolean };

export type MatrixCell = {
  key: string;
  label: string | null;
  status: string | null;
  anchors: MatrixAnchor[];
  rows: FieldRow[];
};

export type MatrixView = { cells: MatrixCell[]; rows: FieldRow[] };

export type Intervention = {
  operator: string | null;
  stage: string | null;
  result: string | null;
  evidence: string[];
  rows: FieldRow[];
};

export type InterventionsView = { items: Intervention[]; rows: FieldRow[] };

export type DiagnosisView = { layers: Entry[]; rows: FieldRow[] };

export type EffectKey = 'ontology' | 'harness' | 'interaction' | 'total';

export type EffectRow = {
  key: EffectKey;
  label: string;
  value: number | null;
  low: number | null;
  high: number | null;
};

export type EffectsView = { rows: EffectRow[]; extra: FieldRow[] };

export type GateConclusion = {
  conclusion: string | null;
  reasons: string[];
  rows: FieldRow[];
};

export type CounterfactualReport = CounterfactualRunSummary & {
  phase: RunPhase;
  message: string | null;
  gate_note: string | null;
  diagnosis: DiagnosisView | null;
  interventions: InterventionsView | null;
  matrix: MatrixView | null;
  effects: EffectsView | null;
  gate: GateConclusion | null;
  extra: FieldRow[];
};

export type CounterfactualFailureKind =
  | 'unauthenticated'
  | 'forbidden'
  | 'not_found'
  | 'conflict'
  | 'invalid_input'
  | 'invalid'
  | 'unavailable';

export class CounterfactualError extends Error {
  readonly kind: CounterfactualFailureKind;

  constructor(kind: CounterfactualFailureKind, message: string) {
    super(message);
    this.name = 'CounterfactualError';
    this.kind = kind;
  }
}

export type StartRunInput = { caseId: string; idempotencyKey: string };

export type CounterfactualSession = {
  listCases(signal?: AbortSignal): Promise<CounterfactualCase[]>;
  listRuns(signal?: AbortSignal): Promise<CounterfactualRunSummary[]>;
  startRun(input: StartRunInput, signal?: AbortSignal): Promise<CounterfactualRunSummary>;
  readRun(runId: string, signal?: AbortSignal): Promise<CounterfactualReport>;
};

const CELL_ORDER = ['A', 'B', 'C', 'D'];
const CELL_KEY_KEYS = ['cell', 'arm', 'id', 'key', 'slot'];
const CELL_LABEL_KEYS = ['label', 'name', 'title', 'description'];
const CELL_STATUS_KEYS = ['status', 'state'];
const INTERVENTION_OPERATOR_KEYS = ['operator', 'operator_name', 'name', 'intervention', 'oracle', 'id'];
const INTERVENTION_STAGE_KEYS = ['stage', 'seam', 'phase', 'injection_point', 'target', 'hook', 'layer'];
const INTERVENTION_RESULT_KEYS = ['result', 'outcome', 'verdict', 'status', 'restored'];
const INTERVENTION_NOTE_KEYS = ['result_note'];
const INTERVENTION_RECOVERED_KEYS = ['recovered'];
const INTERVENTION_EVIDENCE_KEYS = [
  'evidence',
  'evidence_refs',
  'evidence_references',
  'evidence_ids',
  'references',
];
/** 证据引用对象里按固定顺序展示的字段；被服务端裁剪为空的字段略去，不回填、不伪造。 */
const EVIDENCE_FIELDS: { key: string; label: string }[] = [
  { key: 'trace_id', label: '轨迹' },
  { key: 'question_id', label: '题目' },
  { key: 'seed', label: '种子' },
  { key: 'terminal', label: '终态' },
];
const DIAGNOSIS_LABEL_KEYS = ['layer', 'name', 'label', 'stage', 'question', 'id', 'step'];
const DIAGNOSIS_ARRAY_KEYS = ['layers', 'tree', 'items', 'steps', 'nodes'];
const INTERVENTION_ARRAY_KEYS = ['interventions', 'items', 'records', 'operators'];
const MATRIX_ARRAY_KEYS = ['cells', 'arms', 'grid', 'items'];
const GATE_CONCLUSION_KEYS = ['conclusion', 'decision', 'status', 'verdict', 'result', 'outcome'];
const GATE_REASON_KEYS = ['reasons', 'reason', 'messages', 'message', 'details'];
const METRIC_NAME_KEYS = ['metric', 'id', 'name', 'key', 'label'];
const REPORT_KNOWN_KEYS = [
  'id',
  'case_id',
  'status',
  'diagnosis',
  'interventions',
  'matrix',
  'effects',
  'confidence_intervals',
  'gate',
  'gate_reason',
  'error',
  'reason',
  'blocked_reason',
  'notes',
  'failures',
];
const REPORT_MESSAGE_KEYS = ['error', 'reason', 'blocked_reason'];

const EFFECT_FIELDS: { key: EffectKey; label: string; aliases: string[] }[] = [
  { key: 'ontology', label: '本体独立效应', aliases: ['ontology_pp', 'ontology'] },
  { key: 'harness', label: 'Harness 独立效应', aliases: ['harness_pp', 'harness'] },
  { key: 'interaction', label: '交互项', aliases: ['interaction_pp', 'interaction'] },
  { key: 'total', label: '总增益', aliases: ['total_pp', 'total'] },
];

function toCounterfactualError(cause: unknown): CounterfactualError {
  if (cause instanceof CounterfactualError) return cause;
  if (cause instanceof ContractError) return new CounterfactualError('invalid', cause.message);
  return new CounterfactualError('unavailable', describeError(cause));
}

function firstString(source: JsonRecord, keys: readonly string[]): string | null {
  for (const key of keys) {
    const value = source[key];
    if (typeof value === 'string' && value !== '') return value;
  }
  return null;
}

function firstPresent(source: JsonRecord, keys: readonly string[]): unknown {
  for (const key of keys) {
    if (source[key] !== undefined && source[key] !== null) return source[key];
  }
  return null;
}

function formatNumber(value: number): string {
  return String(Number(value.toFixed(6)));
}

/** 通过率与效应同口径：后端统一给百分点（0..100），不再按 0..1 比例二次换算。 */
function formatPassRate(value: number): string {
  return `${formatNumber(value)}%`;
}

function anchorOf(key: AnchorKey, label: string, source: JsonRecord): MatrixAnchor {
  for (const alias of ANCHOR_ALIASES[key]) {
    const value = source[alias];
    if (value === undefined || value === null) continue;
    if (typeof value === 'number' && Number.isFinite(value)) {
      const text = key === 'pass_rate' ? formatPassRate(value) : formatNumber(value);
      return { key, label, text, missing: false };
    }
    const text = Array.isArray(value) ? value.map((item) => formatValue(item)).join('、') : formatValue(value);
    return { key, label, text, missing: false };
  }
  return { key, label, text: '服务端未提供', missing: true };
}

function parseCell(value: unknown, context: string, keyFallback: string | null): MatrixCell {
  const source = asRecord(value, context);
  const consumed = [
    ...CELL_KEY_KEYS,
    ...CELL_LABEL_KEYS,
    ...CELL_STATUS_KEYS,
    ...Object.values(ANCHOR_ALIASES).flat(),
  ];
  return {
    key: firstString(source, CELL_KEY_KEYS) ?? keyFallback ?? context,
    label: firstString(source, CELL_LABEL_KEYS),
    status: firstString(source, CELL_STATUS_KEYS),
    anchors: MATRIX_ANCHOR_FIELDS.map((field) => anchorOf(field.key, field.label, source)),
    rows: rowsOf(source, consumed),
  };
}

function orderCells(cells: MatrixCell[]): MatrixCell[] {
  const rank = (cell: MatrixCell) => {
    const index = CELL_ORDER.indexOf(cell.key.trim().toUpperCase());
    return index === -1 ? CELL_ORDER.length : index;
  };
  return [...cells].sort((left, right) => rank(left) - rank(right));
}

function isBlank(value: unknown): boolean {
  return value === null || value === undefined || value === '';
}

/** 干预结果：后端给布尔 `recovered` 与文本 `result_note`，布尔映射为可读结论后与文本合并。 */
function interventionResult(source: JsonRecord): string | null {
  const text = firstString(source, INTERVENTION_RESULT_KEYS);
  if (text) return text;
  const parts: string[] = [];
  const recovered = firstPresent(source, INTERVENTION_RECOVERED_KEYS);
  if (typeof recovered === 'boolean') parts.push(recovered ? '已恢复' : '未恢复');
  const note = firstString(source, INTERVENTION_NOTE_KEYS);
  if (note) parts.push(note);
  return parts.length > 0 ? parts.join('：') : null;
}

/** 一条证据引用 → 可读文本；对象按登记字段展开，被裁剪为空的字段（如 trace_id）不补。 */
function formatEvidence(item: unknown): string | null {
  if (typeof item === 'string') return item === '' ? null : item;
  if (!isRecord(item)) return isBlank(item) ? null : formatValue(item);
  const known = new Set(EVIDENCE_FIELDS.map((field) => field.key));
  const parts: string[] = [];
  for (const field of EVIDENCE_FIELDS) {
    if (isBlank(item[field.key])) continue;
    parts.push(`${field.label} ${formatValue(item[field.key])}`);
  }
  for (const [key, value] of Object.entries(item)) {
    if (known.has(key) || isBlank(value)) continue;
    parts.push(`${key}=${formatValue(value)}`);
  }
  return parts.length > 0 ? parts.join('，') : null;
}

function parseEvidence(source: JsonRecord): string[] {
  const raw = firstPresent(source, INTERVENTION_EVIDENCE_KEYS);
  const items = typeof raw === 'string' ? [raw] : Array.isArray(raw) ? raw : [];
  return items.map(formatEvidence).filter((text): text is string => text !== null);
}

function parseIntervention(value: unknown, context: string, operatorFallback: string | null): Intervention {
  const source = asRecord(value, context);
  return {
    operator: firstString(source, INTERVENTION_OPERATOR_KEYS) ?? operatorFallback,
    stage: firstString(source, INTERVENTION_STAGE_KEYS),
    result: interventionResult(source),
    evidence: parseEvidence(source),
    rows: rowsOf(source, [
      ...INTERVENTION_OPERATOR_KEYS,
      ...INTERVENTION_STAGE_KEYS,
      ...INTERVENTION_RESULT_KEYS,
      ...INTERVENTION_NOTE_KEYS,
      ...INTERVENTION_RECOVERED_KEYS,
      ...INTERVENTION_EVIDENCE_KEYS,
    ]),
  };
}

/**
 * 一段"已生成才有"的载荷拆成三部分：条目数组、以键标识的条目映射、以及其余可展示的行。
 * 数组、对象与标量都接受，标量只保留原值行，不猜结构。
 */
function splitSection(
  value: unknown,
  label: string,
  arrayKeys: readonly string[],
): { items: unknown[]; keyed: [string, JsonRecord][]; rows: FieldRow[] } {
  if (Array.isArray(value)) return { items: value, keyed: [], rows: [] };
  if (!isRecord(value)) return { items: [], keyed: [], rows: [{ label, value: formatValue(value) }] };
  const arrayKey = arrayKeys.find((key) => Array.isArray(value[key]));
  if (arrayKey) return { items: readArray(value, arrayKey, label), keyed: [], rows: rowsOf(value, [arrayKey]) };
  const entries = Object.entries(value);
  if (entries.length > 0 && entries.every(([, item]) => isRecord(item))) {
    return { items: [], keyed: entries as [string, JsonRecord][], rows: [] };
  }
  return { items: [], keyed: [], rows: rowsOf(value) };
}

function parseDiagnosis(value: unknown): DiagnosisView | null {
  if (value === null || value === undefined) return null;
  const section = splitSection(value, 'diagnosis', DIAGNOSIS_ARRAY_KEYS);
  return {
    layers: section.keyed.length
      ? section.keyed.map(([key, item]) => ({ label: key, rows: rowsOf(item) }))
      : parseEntries(section.items, 'diagnosis', DIAGNOSIS_LABEL_KEYS),
    rows: section.rows,
  };
}

function parseInterventions(value: unknown): InterventionsView | null {
  if (value === null || value === undefined) return null;
  const section = splitSection(value, 'interventions', INTERVENTION_ARRAY_KEYS);
  const items = section.keyed.length
    ? section.keyed.map(([key, item]) => parseIntervention(item, `interventions.${key}`, key))
    : section.items.map((item, index) => parseIntervention(item, `interventions[${index}]`, null));
  return { items, rows: section.rows };
}

function parseMatrix(value: unknown): MatrixView | null {
  if (value === null || value === undefined) return null;
  const section = splitSection(value, 'matrix', MATRIX_ARRAY_KEYS);
  const cells = section.keyed.length
    ? section.keyed.map(([key, item]) => parseCell(item, `matrix.${key}`, key))
    : section.items.map((item, index) => parseCell(item, `matrix[${index}]`, null));
  return { cells: orderCells(cells), rows: section.rows };
}

function metricNumber(container: unknown, aliases: readonly string[]): number | null {
  if (Array.isArray(container)) {
    for (const alias of aliases) {
      const item = container.find((entry) => isRecord(entry) && firstString(entry, METRIC_NAME_KEYS) === alias);
      if (!isRecord(item)) continue;
      const value = item.value ?? item[alias];
      if (typeof value === 'number' && Number.isFinite(value)) return value;
    }
    return null;
  }
  if (!isRecord(container)) return null;
  for (const alias of aliases) {
    const value = container[alias];
    if (typeof value === 'number' && Number.isFinite(value)) return value;
  }
  return null;
}

function boundNumber(container: unknown, aliases: readonly string[], keys: readonly string[]): number | null {
  let entry: unknown = null;
  if (Array.isArray(container)) {
    for (const alias of aliases) {
      const found = container.find((item) => isRecord(item) && firstString(item, METRIC_NAME_KEYS) === alias);
      if (found !== undefined) {
        entry = found;
        break;
      }
    }
  } else if (isRecord(container)) {
    for (const alias of aliases) {
      if (alias in container) {
        entry = container[alias];
        break;
      }
    }
  }
  if (!isRecord(entry)) return null;
  for (const key of keys) {
    const value = entry[key];
    if (typeof value === 'number' && Number.isFinite(value)) return value;
  }
  return null;
}

function isEmptyPayload(value: unknown): boolean {
  if (value === null || value === undefined) return true;
  if (Array.isArray(value)) return value.length === 0;
  if (isRecord(value)) return Object.keys(value).length === 0;
  return false;
}

/** 效应点估计与置信区间按同名指标合并成四行；两侧都没有任何指标时整段视为尚未生成。 */
function parseEffects(effects: unknown, intervals: unknown): EffectsView | null {
  if (isEmptyPayload(effects) && isEmptyPayload(intervals)) return null;
  const consumed = EFFECT_FIELDS.flatMap((field) => field.aliases);
  const extra = [
    ...(isRecord(effects) ? rowsOf(effects, consumed) : []),
    ...(isRecord(intervals) ? rowsOf(intervals, [...consumed, 'low_pp', 'high_pp', 'low', 'high']) : []),
  ];
  return {
    rows: EFFECT_FIELDS.map((field) => ({
      key: field.key,
      label: field.label,
      value: metricNumber(effects, field.aliases),
      low: boundNumber(intervals, field.aliases, ['low_pp', 'low']),
      high: boundNumber(intervals, field.aliases, ['high_pp', 'high']),
    })),
    extra,
  };
}

function parseGate(value: unknown): GateConclusion | null {
  if (value === null || value === undefined) return null;
  if (!isRecord(value)) return { conclusion: null, reasons: [], rows: [{ label: 'gate', value: formatValue(value) }] };
  const rawReasons = firstPresent(value, GATE_REASON_KEYS);
  const reasons =
    typeof rawReasons === 'string'
      ? [rawReasons]
      : Array.isArray(rawReasons)
        ? rawReasons.map((item) => formatValue(item))
        : [];
  return {
    conclusion: firstString(value, GATE_CONCLUSION_KEYS),
    reasons,
    rows: rowsOf(value, [...GATE_CONCLUSION_KEYS, ...GATE_REASON_KEYS]),
  };
}

function parseCase(value: unknown, context: string): CounterfactualCase {
  const source = asRecord(value, context);
  return {
    id: readString(source, 'id', context),
    title: readString(source, 'title', context),
    domains: readStrings(source, 'domains', context),
    can_run: readBoolean(source, 'can_run', context),
  };
}

function parseSummary(value: unknown, context: string): CounterfactualRunSummary {
  const source = asRecord(value, context);
  return {
    id: readString(source, 'id', context),
    case_id: readString(source, 'case_id', context),
    status: readString(source, 'status', context),
  };
}

function noteTexts(value: unknown): string[] {
  if (typeof value === 'string') return value === '' ? [] : [value];
  if (!Array.isArray(value)) return [];
  return value.filter((item) => !isBlank(item)).map((item) => formatValue(item));
}

function failureTexts(value: unknown): string[] {
  if (!Array.isArray(value)) return [];
  return value
    .map((item) => {
      if (!isRecord(item)) return isBlank(item) ? '' : formatValue(item);
      const id = firstString(item, ['id', 'code', 'kind']);
      const detail = firstString(item, ['detail', 'message', 'reason']);
      if (id && detail) return `${id}：${detail}`;
      return detail ?? id ?? formatValue(item);
    })
    .filter((text) => text !== '');
}

/** 服务端说明：优先单字段；后端未完成或被阻断时把 `notes` 与 `failures` 汇总成可读说明。 */
function reportMessage(source: JsonRecord): string | null {
  const explicit = firstString(source, REPORT_MESSAGE_KEYS);
  if (explicit) return explicit;
  const parts = [...noteTexts(source.notes), ...failureTexts(source.failures)];
  return parts.length > 0 ? parts.join('；') : null;
}

function parseReport(value: unknown, context = 'CounterfactualReport'): CounterfactualReport {
  const source = asRecord(value, context);
  const summary = parseSummary(source, context);
  return {
    ...summary,
    phase: phaseOf(summary.status),
    message: reportMessage(source),
    gate_note: readNullableString(source, 'gate_reason', context),
    diagnosis: parseDiagnosis(source.diagnosis),
    interventions: parseInterventions(source.interventions),
    matrix: parseMatrix(source.matrix),
    effects: parseEffects(source.effects, source.confidence_intervals),
    gate: parseGate(source.gate),
    extra: rowsOf(source, REPORT_KNOWN_KEYS),
  };
}

async function failureFrom(response: Response): Promise<CounterfactualError> {
  const detail = await readErrorDetail(response);
  const suffix = detail ? `（${detail}）` : '';
  if (response.status === 401) {
    return new CounterfactualError('unauthenticated', `归因与反事实接口拒绝访问：凭据缺失或无效${suffix}`);
  }
  if (response.status === 403) {
    return new CounterfactualError('forbidden', `当前身份没有该操作权限${suffix}`);
  }
  if (response.status === 404) {
    return new CounterfactualError('not_found', `预置故障或运行不存在，或当前身份不可见${suffix}`);
  }
  if (response.status === 409) {
    return new CounterfactualError('conflict', `提交被拒绝：幂等键冲突${suffix}`);
  }
  if (response.status === 422) {
    return new CounterfactualError('invalid_input', `提交输入无效${suffix}`);
  }
  return new CounterfactualError('unavailable', `请求失败（HTTP ${response.status}）${suffix}`);
}

/**
 * 凭据为空时表示匿名访问：不带 `Authorization`，由服务端返回 401。
 */
export function openCounterfactualSession(credential: string): CounterfactualSession {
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
      throw new CounterfactualError('unavailable', `无法连接归因与反事实接口：${describeError(cause)}`);
    }
  }

  async function readJson(
    path: string,
    init: { method?: string; body?: string; idempotencyKey?: string } = {},
    signal?: AbortSignal,
  ): Promise<unknown> {
    const response = await send(path, init, signal);
    if (!response.ok) throw await failureFrom(response);
    return parseJson(await response.text(), '归因与反事实响应');
  }

  async function guard<T>(signal: AbortSignal | undefined, run: () => Promise<T>): Promise<T> {
    try {
      return await run();
    } catch (cause) {
      if (signal?.aborted) throw cause;
      throw toCounterfactualError(cause);
    }
  }

  return {
    listCases(signal) {
      return guard(signal, async () => {
        const payload = asRecord(await readJson('/api/counterfactual/cases', {}, signal), 'CaseList');
        return readArray(payload, 'cases', 'CaseList').map((item, index) =>
          parseCase(item, `Case[${index}]`),
        );
      });
    },

    listRuns(signal) {
      return guard(signal, async () => {
        const payload = asRecord(await readJson('/api/counterfactual/runs', {}, signal), 'RunList');
        return readArray(payload, 'runs', 'RunList').map((item, index) =>
          parseSummary(item, `Run[${index}]`),
        );
      });
    },

    startRun(input, signal) {
      return guard(signal, async () => {
        if (!input.caseId) throw new CounterfactualError('invalid_input', 'case_id 不能为空');
        if (!input.idempotencyKey) throw new CounterfactualError('invalid_input', 'Idempotency-Key 不能为空');
        const payload = await readJson(
          '/api/counterfactual/runs',
          {
            method: 'POST',
            idempotencyKey: input.idempotencyKey,
            body: JSON.stringify({ case_id: input.caseId }),
          },
          signal,
        );
        return parseSummary(payload, 'RunReceipt');
      });
    },

    readRun(runId, signal) {
      return guard(signal, async () =>
        parseReport(await readJson(`/api/counterfactual/runs/${encodeURIComponent(runId)}`, {}, signal)),
      );
    },
  };
}
