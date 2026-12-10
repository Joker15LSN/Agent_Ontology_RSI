/**
 * 工作台与同源后端之间的 HTTP 公共部分。
 *
 * - `isRecord`：JSON 载荷的窄化判断，两个接口层共用。
 * - `readErrorDetail`：读取错误体里的 `detail`／`message` 或原文，取不到时返回空串。
 * - `readErrorMessage`：在 `readErrorDetail` 之外补上状态码前缀，供展示用。
 * - `describeError`：把未知异常转成可展示的文本。
 */

export type JsonRecord = Record<string, unknown>;

export function isRecord(value: unknown): value is JsonRecord {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export function describeError(cause: unknown): string {
  return cause instanceof Error ? cause.message : String(cause);
}

export async function readErrorDetail(response: Response): Promise<string> {
  let text: string;
  try {
    text = await response.text();
  } catch {
    return '';
  }
  if (!text) return '';
  try {
    const parsed: unknown = JSON.parse(text);
    if (isRecord(parsed)) {
      const detail = typeof parsed.detail === 'string' ? parsed.detail : parsed.message;
      if (typeof detail === 'string' && detail) return detail;
    }
  } catch {
    // 非 JSON 错误体按原文展示。
  }
  return text;
}

export async function readErrorMessage(response: Response): Promise<string> {
  const prefix = `请求失败（HTTP ${response.status}）`;
  const detail = await readErrorDetail(response);
  return detail ? `${prefix}：${detail}` : prefix;
}
