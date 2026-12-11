/**
 * 契约未规定取值的载荷：按可展示的行与条目归一，供优化候选与版本中心两个接口层共用。
 *
 * - 文档化字段（候选基础字段、门控 id/tier/status/reason、发布包 id/status/revision/weight_percent/
 *   allowed_actions）由各接口层严格读取；本模块只处理"形状合法即可展示"的部分：
 *   既不猜测语义，也不拒绝后端追加的向后兼容字段。
 * - 违反形状一律抛 `ContractError`，由各接口层映射成自己的 `invalid` 失败，不静默补齐。
 * - `statusTone` 只把服务端给出的状态原样归到三种展示色调；未知、等待、未运行与缺失一律是
 *   `neutral`，因此页面不会把等待或缺失误呈为通过。
 */

import { isRecord, type JsonRecord } from './http';

export class ContractError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'ContractError';
  }
}

export type FieldRow = { label: string; value: string };

export type Entry = { label: string; rows: FieldRow[] };

export type StatusTone = 'pass' | 'fail' | 'neutral';

const DEFAULT_LABEL_KEYS = ['label', 'name', 'title', 'id', 'metric', 'key', 'step'];
const PASS_TOKENS = new Set(['pass', 'passed', 'ok', 'satisfied', 'met', 'accept', 'accepted']);
const FAIL_TOKENS = new Set([
  'fail',
  'failed',
  'reject',
  'rejected',
  'blocked',
  'violated',
  'error',
  'incompatible',
]);

export function statusTone(status: string | null): StatusTone {
  if (!status) return 'neutral';
  const token = status.trim().toLowerCase();
  if (PASS_TOKENS.has(token)) return 'pass';
  if (FAIL_TOKENS.has(token)) return 'fail';
  return 'neutral';
}

export function asRecord(value: unknown, context: string): JsonRecord {
  if (!isRecord(value)) throw new ContractError(`${context} 不是 JSON 对象`);
  return value;
}

export function readString(source: JsonRecord, key: string, context: string): string {
  const value = source[key];
  if (typeof value !== 'string') throw new ContractError(`${context}.${key} 缺失或不是字符串`);
  return value;
}

export function readNullableString(source: JsonRecord, key: string, context: string): string | null {
  const value = source[key];
  if (value === null || value === undefined) return null;
  if (typeof value !== 'string') throw new ContractError(`${context}.${key} 不是字符串或 null`);
  return value;
}

export function readInteger(source: JsonRecord, key: string, context: string): number {
  const value = source[key];
  if (typeof value !== 'number' || !Number.isInteger(value)) {
    throw new ContractError(`${context}.${key} 缺失或不是整数`);
  }
  return value;
}

export function readBoolean(source: JsonRecord, key: string, context: string): boolean {
  const value = source[key];
  if (typeof value !== 'boolean') throw new ContractError(`${context}.${key} 缺失或不是布尔值`);
  return value;
}

export function readArray(source: JsonRecord, key: string, context: string): unknown[] {
  const value = source[key];
  if (!Array.isArray(value)) throw new ContractError(`${context}.${key} 缺失或不是数组`);
  return value;
}

export function readOptionalArray(source: JsonRecord, key: string, context: string): unknown[] {
  const value = source[key];
  if (value === null || value === undefined) return [];
  if (!Array.isArray(value)) throw new ContractError(`${context}.${key} 不是数组或 null`);
  return value;
}

export function readStrings(source: JsonRecord, key: string, context: string): string[] {
  return readArray(source, key, context).map((item, index) => {
    if (typeof item !== 'string') throw new ContractError(`${context}.${key}[${index}] 不是字符串`);
    return item;
  });
}

export function readOptionalStrings(source: JsonRecord, key: string, context: string): string[] {
  return readOptionalArray(source, key, context).map((item, index) => {
    if (typeof item !== 'string') throw new ContractError(`${context}.${key}[${index}] 不是字符串或 null`);
    return item;
  });
}

export function parseJson(text: string, context: string): unknown {
  try {
    return JSON.parse(text);
  } catch {
    throw new ContractError(`${context} 不是合法 JSON`);
  }
}

export function formatValue(value: unknown): string {
  if (value === null || value === undefined) return '—';
  if (typeof value === 'string') return value;
  if (typeof value === 'number' || typeof value === 'boolean') return String(value);
  try {
    return JSON.stringify(value) ?? '—';
  } catch {
    return String(value);
  }
}

function labelKeyOf(source: JsonRecord, labelKeys: readonly string[]): string | null {
  return labelKeys.find((key) => typeof source[key] === 'string' && source[key] !== '') ?? null;
}

export function rowsOf(source: JsonRecord, skip: readonly string[] = []): FieldRow[] {
  return Object.entries(source)
    .filter(([key]) => !skip.includes(key))
    .map(([key, value]) => ({ label: key, value: formatValue(value) }));
}

/** 键值映射或数组 → 行；`null`／缺省 → 空数组。 */
export function parseRows(value: unknown, context: string): FieldRow[] {
  if (value === null || value === undefined) return [];
  if (isRecord(value)) return rowsOf(value);
  if (Array.isArray(value)) {
    return value.map((item, index) => {
      const itemContext = `${context}[${index}]`;
      if (!isRecord(item)) return { label: itemContext, value: formatValue(item) };
      const labelKey = labelKeyOf(item, DEFAULT_LABEL_KEYS);
      const rows = rowsOf(item, labelKey ? [labelKey] : []);
      return {
        label: labelKey ? String(item[labelKey]) : itemContext,
        value: rows.map((row) => `${row.label}=${row.value}`).join('；'),
      };
    });
  }
  throw new ContractError(`${context} 不是对象、数组或 null`);
}

/** 对象或对象数组 → 条目（标签 + 行）；`null`／缺省 → 空数组。 */
export function parseEntries(
  value: unknown,
  context: string,
  labelKeys: readonly string[] = DEFAULT_LABEL_KEYS,
): Entry[] {
  if (value === null || value === undefined) return [];
  if (Array.isArray(value)) {
    return value.map((item, index) => {
      const itemContext = `${context}[${index}]`;
      if (!isRecord(item)) return { label: itemContext, rows: [{ label: 'value', value: formatValue(item) }] };
      const labelKey = labelKeyOf(item, labelKeys);
      return {
        label: labelKey ? String(item[labelKey]) : itemContext,
        rows: rowsOf(item, labelKey ? [labelKey] : []),
      };
    });
  }
  if (isRecord(value)) {
    const labelKey = labelKeyOf(value, labelKeys);
    return [
      {
        label: labelKey ? String(value[labelKey]) : context,
        rows: rowsOf(value, labelKey ? [labelKey] : []),
      },
    ];
  }
  throw new ContractError(`${context} 不是对象、数组或 null`);
}
