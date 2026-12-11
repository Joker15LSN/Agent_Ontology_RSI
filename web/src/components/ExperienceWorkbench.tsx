import { useEffect, useRef, useState } from 'react';
import type { Trajectory } from '../api';
import {
  EXPERIENCE_STAGES,
  openExperienceSession,
  type ExperienceDetail,
  type ExperienceSession,
  type ExperienceStage,
  type ExperienceSummary,
} from '../experience';
import { describeError } from '../http';

type PanelStatus = 'idle' | 'loading' | 'ready' | 'failed';
type Panel<T> = { status: PanelStatus; data: T | null; message: string };

type SlotName = 'list' | 'detail';
type Slot = { seq: number; controller: AbortController | null };

export const STAGE_TEXT: Record<ExperienceStage, string> = {
  episode: 'Episode（单任务摘要）',
  pattern: 'Pattern（复现模式）',
  verified: 'Verified Experience（验证经验）',
};

const DEFAULT_LIMIT = '10';

/** 打开证据轨迹：回放请求由发起点击时的会话提供，身份切换后调用方负责作废。 */
type TraceOpener = (traceId: string, load: (signal: AbortSignal) => Promise<Trajectory>) => void;

function idlePanel<T>(): Panel<T> {
  return { status: 'idle', data: null, message: '' };
}

function parsePositiveInteger(raw: string): number | null {
  const trimmed = raw.trim();
  if (!/^\d+$/.test(trimmed)) return null;
  const value = Number(trimmed);
  return value >= 1 ? value : null;
}

export function ExperienceWorkbench({
  onOpenTrace,
  onIdentityReset,
  hidden = false,
}: {
  onOpenTrace?: TraceOpener;
  onIdentityReset?: () => void;
  hidden?: boolean;
}) {
  const [draft, setDraft] = useState('');
  const [connected, setConnected] = useState(false);
  const [stage, setStage] = useState<ExperienceStage>('episode');
  const [limit, setLimit] = useState(DEFAULT_LIMIT);
  const [filterMessage, setFilterMessage] = useState('');
  const [list, setList] = useState<Panel<ExperienceSummary[]>>(idlePanel);
  const [detail, setDetail] = useState<Panel<ExperienceDetail>>(idlePanel);
  const [entryIdDraft, setEntryIdDraft] = useState('');

  const sessionRef = useRef<ExperienceSession | null>(null);
  const slots = useRef<Record<SlotName, Slot>>({
    list: { seq: 0, controller: null },
    detail: { seq: 0, controller: null },
  });

  useEffect(
    () => () => {
      for (const slot of Object.values(slots.current)) {
        slot.controller?.abort();
        slot.controller = null;
        slot.seq += 1;
      }
    },
    [],
  );

  // 每次请求占用一个序号：中止在途请求并让迟到响应失效，避免旧身份的内容覆盖当前身份。
  function begin(name: SlotName): { signal: AbortSignal; current: () => boolean } {
    const slot = slots.current[name];
    slot.controller?.abort();
    const controller = new AbortController();
    slot.controller = controller;
    slot.seq += 1;
    const seq = slot.seq;
    return {
      signal: controller.signal,
      current: () => slot.seq === seq && !controller.signal.aborted,
    };
  }

  function resetIdentityState() {
    onIdentityReset?.();
    for (const slot of Object.values(slots.current)) {
      slot.controller?.abort();
      slot.controller = null;
      slot.seq += 1;
    }
    sessionRef.current = null;
    setList(idlePanel);
    setDetail(idlePanel);
    setStage('episode');
    setLimit(DEFAULT_LIMIT);
    setFilterMessage('');
    setEntryIdDraft('');
  }

  async function loadList(session: ExperienceSession, query: { stage: ExperienceStage; limit: number }) {
    const { signal, current } = begin('list');
    setList({ status: 'loading', data: null, message: '' });
    try {
      const entries = await session.listEntries(query, signal);
      if (!current()) return;
      setList({ status: 'ready', data: entries, message: '' });
    } catch (cause) {
      if (!current()) return;
      setList({ status: 'failed', data: null, message: describeError(cause) });
    }
  }

  async function loadDetail(session: ExperienceSession, entryId: string) {
    const { signal, current } = begin('detail');
    setDetail({ status: 'loading', data: null, message: '' });
    try {
      const entry = await session.readEntry(entryId, signal);
      if (!current()) return;
      setDetail({ status: 'ready', data: entry, message: '' });
    } catch (cause) {
      if (!current()) return;
      setDetail({ status: 'failed', data: null, message: describeError(cause) });
    }
  }

  function connect(credential: string) {
    resetIdentityState();
    const session = openExperienceSession(credential);
    sessionRef.current = session;
    setConnected(true);
    void loadList(session, { stage: 'episode', limit: Number(DEFAULT_LIMIT) });
  }

  function clearIdentity() {
    resetIdentityState();
    setConnected(false);
    setDraft('');
  }

  function submitFilter() {
    const session = sessionRef.current;
    if (!session) return;
    const parsedLimit = parsePositiveInteger(limit);
    if (parsedLimit === null) {
      setFilterMessage('返回条数必须是 1 或更大的整数。');
      return;
    }
    setFilterMessage('');
    setDetail(idlePanel);
    void loadList(session, { stage, limit: parsedLimit });
  }

  function openEntry(entryId: string) {
    const session = sessionRef.current;
    const id = entryId.trim();
    if (!session || !id) return;
    void loadDetail(session, id);
  }

  const activeId = detail.data?.id ?? '';

  return (
    <section aria-labelledby="experience-heading" hidden={hidden}>
      <h2 id="experience-heading">授权经验浏览</h2>
      <p>
        凭据只用于本页面向同源经验接口发起授权请求，不写入源码、URL 或持久化存储；页面只发送阶段与条数两个查询过滤，
        可见条目、证据 trace_id 与晋升结果都由服务端按当前身份判定。从详情打开证据轨迹时，同源回放沿用当前身份；
        切换或清除身份会撤销该请求并清空已加载的受限轨迹。
      </p>

      <form
        onSubmit={(event) => {
          event.preventDefault();
          connect(draft);
        }}
      >
        <div className="field">
          <label htmlFor="experience-credential">Demo 凭据</label>
          <input
            id="experience-credential"
            type="password"
            autoComplete="off"
            value={draft}
            onChange={(event) => setDraft(event.target.value)}
            placeholder="README 提供的 Demo 凭据，留空则为匿名访问"
          />
        </div>
        <button type="submit">连接身份</button>
        <button type="button" className="secondary" onClick={clearIdentity} disabled={!connected}>
          清除身份
        </button>
      </form>

      {!connected && <p>尚未连接身份。输入 Demo 凭据后连接，或留空验证匿名访问。</p>}

      <h3>经验漏斗</h3>
      <form
        onSubmit={(event) => {
          event.preventDefault();
          submitFilter();
        }}
      >
        <div className="field">
          <label htmlFor="experience-stage">阶段</label>
          <select
            id="experience-stage"
            value={stage}
            onChange={(event) => setStage(event.target.value as ExperienceStage)}
          >
            {EXPERIENCE_STAGES.map((value) => (
              <option key={value} value={value}>
                {STAGE_TEXT[value]}
              </option>
            ))}
          </select>
        </div>
        <div className="field">
          <label htmlFor="experience-limit">返回条数</label>
          <input
            id="experience-limit"
            inputMode="numeric"
            value={limit}
            onChange={(event) => setLimit(event.target.value)}
          />
        </div>
        <button type="submit" disabled={!connected || list.status === 'loading'}>
          查询
        </button>
      </form>
      {filterMessage && <p role="alert">{filterMessage}</p>}

      {list.status === 'idle' && <p>连接身份后按阶段读取当前身份可见的经验条目。</p>}
      {list.status === 'loading' && <p role="status">正在读取经验条目…</p>}
      {list.status === 'failed' && (
        <p role="alert">
          {list.message}{' '}
          <button
            type="button"
            className="secondary"
            onClick={() => {
              const session = sessionRef.current;
              const parsedLimit = parsePositiveInteger(limit);
              if (session && parsedLimit !== null) void loadList(session, { stage, limit: parsedLimit });
            }}
          >
            重试
          </button>
        </p>
      )}
      {list.status === 'ready' && list.data && list.data.length === 0 && (
        <p>当前身份在该阶段没有可见的经验条目。</p>
      )}
      {list.status === 'ready' && list.data && list.data.length > 0 && (
        <ul className="runs">
          {list.data.map((entry) => (
            <li key={entry.id}>
              <button
                type="button"
                className="secondary"
                aria-current={entry.id === activeId ? 'true' : undefined}
                onClick={() => openEntry(entry.id)}
              >
                {entry.title} · {STAGE_TEXT[entry.stage]} · 范围 {entry.scope} · 更新于 {entry.updated_at}
                <span className="identifier">（{entry.id}）</span>
              </button>
              <p className="status">
                {entry.summary}
                {entry.domains.length > 0 ? ` ｜ 业务域：${entry.domains.join('、')}` : ''}
              </p>
            </li>
          ))}
        </ul>
      )}

      <form
        onSubmit={(event) => {
          event.preventDefault();
          openEntry(entryIdDraft);
        }}
      >
        <div className="field">
          <label htmlFor="experience-entry-id">按经验 ID 打开详情</label>
          <input
            id="experience-entry-id"
            value={entryIdDraft}
            onChange={(event) => setEntryIdDraft(event.target.value)}
            placeholder="experience id"
          />
        </div>
        <button type="submit" disabled={!connected || !entryIdDraft.trim()}>
          打开详情
        </button>
      </form>

      <h3>经验详情</h3>
      {detail.status === 'idle' && <p>从列表或经验 ID 打开一条经验查看证据、指标与晋升结果。</p>}
      {detail.status === 'loading' && <p role="status">正在读取经验详情…</p>}
      {detail.status === 'failed' && <p role="alert">{detail.message}</p>}
      {detail.status === 'ready' && detail.data && (
        <div>
          <h4>{detail.data.title}</h4>
          <dl className="anchors">
            <div>
              <dt>经验 ID</dt>
              <dd>{detail.data.id}</dd>
            </div>
            <div>
              <dt>阶段</dt>
              <dd>{STAGE_TEXT[detail.data.stage]}</dd>
            </div>
            <div>
              <dt>范围</dt>
              <dd>{detail.data.scope}</dd>
            </div>
            <div>
              <dt>更新时间</dt>
              <dd>{detail.data.updated_at}</dd>
            </div>
          </dl>
          <p>{detail.data.summary}</p>
          {detail.data.domains.length > 0 && (
            <ul className="chips">
              {detail.data.domains.map((domain) => (
                <li key={domain}>{domain}</li>
              ))}
            </ul>
          )}

          <h4>证据</h4>
          {detail.data.evidence.length === 0 ? (
            <p>服务端未返回证据。</p>
          ) : (
            <ul className="details">
              {detail.data.evidence.map((evidence) => (
                <li key={evidence.id}>
                  <p className="detail-title">
                    {evidence.label}
                    <span className="identifier">（{evidence.id}）</span>
                  </p>
                  {evidence.trace_id ? (
                    <p className="status">
                      trace_id：{evidence.trace_id}{' '}
                      {onOpenTrace && (
                        <button
                          type="button"
                          className="link"
                          onClick={() => {
                            const session = sessionRef.current;
                            const traceId = evidence.trace_id;
                            if (!session || !traceId) return;
                            onOpenTrace(traceId, (signal) => session.readTrace(traceId, signal));
                          }}
                        >
                          在轨迹工作台打开
                        </button>
                      )}
                    </p>
                  ) : (
                    <p className="status">服务端未授权当前身份查看该证据的 trace_id。</p>
                  )}
                </li>
              ))}
            </ul>
          )}

          <h4>指标</h4>
          {detail.data.metrics.length === 0 ? (
            <p>服务端未返回指标。</p>
          ) : (
            <table>
              <thead>
                <tr>
                  <th scope="col">指标</th>
                  <th scope="col">取值</th>
                </tr>
              </thead>
              <tbody>
                {detail.data.metrics.map((row) => (
                  <tr key={row.label}>
                    <th scope="row">{row.label}</th>
                    <td>{row.value}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}

          <h4>晋升与验证结果</h4>
          {detail.data.promotion === null ? (
            <p>服务端未返回晋升记录。</p>
          ) : (
            <table>
              <thead>
                <tr>
                  <th scope="col">字段</th>
                  <th scope="col">取值</th>
                </tr>
              </thead>
              <tbody>
                {detail.data.promotion.map((row) => (
                  <tr key={row.label}>
                    <th scope="row">{row.label}</th>
                    <td>{row.value}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>
      )}
    </section>
  );
}
