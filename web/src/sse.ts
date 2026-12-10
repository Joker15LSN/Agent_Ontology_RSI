/**
 * 两个工作台共用的 SSE 解帧层。
 *
 * 输入：`ReadableStream<Uint8Array>`（同源 `text/event-stream` 响应体）、帧回调与停止谓词。
 * 输出：按 `\n\n` 分帧，忽略注释行，`data:` 多行以换行拼接；`stop()` 为真后不再交付帧并取消读取。
 * 尾部残留的未闭合块在流结束时补交付一次，因此末帧没有空行分隔时同样可解析。
 */

export type RawFrame = { event: string; data: string };

const FRAME_SEPARATOR = /\r?\n\r?\n/;

export function parseBlock(block: string): RawFrame | null {
  let event = 'message';
  const data: string[] = [];
  for (const line of block.split(/\r?\n/)) {
    if (line.startsWith(':')) continue;
    if (line.startsWith('event:')) event = line.slice('event:'.length).trim();
    else if (line.startsWith('data:')) data.push(line.slice('data:'.length).replace(/^ /, ''));
  }
  return data.length > 0 ? { event, data: data.join('\n') } : null;
}

export async function readFrames(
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
