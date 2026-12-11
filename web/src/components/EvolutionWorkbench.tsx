import { useEffect, useRef, useState } from 'react';
import {
  openEvolutionSession,
  type CandidateDetail,
  type CandidateSummary,
  type EvolutionSession,
} from '../evolution';
import { describeError } from '../http';
import { CandidateDetail as CandidateDetailView } from './CandidateDetail';

type PanelStatus = 'idle' | 'loading' | 'ready' | 'failed';
type Panel<T> = { status: PanelStatus; data: T | null; message: string };

type SlotName = 'list' | 'detail';
type Slot = { seq: number; controller: AbortController | null };

function idlePanel<T>(): Panel<T> {
  return { status: 'idle', data: null, message: '' };
}

export function EvolutionWorkbench({
  onOpenRelease,
}: {
  onOpenRelease?: (releaseId: string) => void;
}) {
  const [draft, setDraft] = useState('');
  const [connected, setConnected] = useState(false);
  const [list, setList] = useState<Panel<CandidateSummary[]>>(idlePanel);
  const [detail, setDetail] = useState<Panel<CandidateDetail>>(idlePanel);
  const [candidateIdDraft, setCandidateIdDraft] = useState('');

  const sessionRef = useRef<EvolutionSession | null>(null);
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

  // 每次请求占用一个序号：中止在途请求并让迟到响应失效，避免旧身份或旧候选覆盖当前视图。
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

  /** 身份切换或清除：撤销在途请求，并清空上一身份已加载的全部内容与草稿。 */
  function resetIdentityState() {
    for (const slot of Object.values(slots.current)) {
      slot.controller?.abort();
      slot.controller = null;
      slot.seq += 1;
    }
    sessionRef.current = null;
    setList(idlePanel);
    setDetail(idlePanel);
    setCandidateIdDraft('');
  }

  async function loadList(session: EvolutionSession) {
    const { signal, current } = begin('list');
    setList({ status: 'loading', data: null, message: '' });
    try {
      const candidates = await session.listCandidates(signal);
      if (!current()) return;
      setList({ status: 'ready', data: candidates, message: '' });
    } catch (cause) {
      if (!current()) return;
      setList({ status: 'failed', data: null, message: describeError(cause) });
    }
  }

  async function loadDetail(session: EvolutionSession, candidateId: string) {
    const { signal, current } = begin('detail');
    setDetail({ status: 'loading', data: null, message: '' });
    try {
      const candidate = await session.readCandidate(candidateId, signal);
      if (!current()) return;
      setDetail({ status: 'ready', data: candidate, message: '' });
    } catch (cause) {
      if (!current()) return;
      setDetail({ status: 'failed', data: null, message: describeError(cause) });
    }
  }

  function connect(credential: string) {
    resetIdentityState();
    const session = openEvolutionSession(credential);
    sessionRef.current = session;
    setConnected(true);
    void loadList(session);
  }

  function clearIdentity() {
    resetIdentityState();
    setConnected(false);
    setDraft('');
  }

  function openCandidate(candidateId: string) {
    const session = sessionRef.current;
    const id = candidateId.trim();
    if (!session || !id) return;
    void loadDetail(session, id);
  }

  const activeId = detail.data?.id ?? '';

  return (
    <section aria-labelledby="evolution-heading">
      <h2 id="evolution-heading">Harness 优化候选</h2>
      <p>
        凭据只用于本页面向同源优化接口发起授权请求，不写入源码、URL 或持久化存储；可见候选、指标与门控条目都由服务端按身份判定。
        页面只展示服务端给出的报告数值与状态：未运行、无权限或缺失一律显示为空值，不按通过处理。
      </p>

      <form
        onSubmit={(event) => {
          event.preventDefault();
          connect(draft);
        }}
      >
        <div className="field">
          <label htmlFor="evolution-credential">Demo 凭据</label>
          <input
            id="evolution-credential"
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

      <h3>候选队列</h3>
      {list.status === 'idle' && <p>连接身份后显示当前身份可见的优化候选。</p>}
      {list.status === 'loading' && <p role="status">正在读取候选队列…</p>}
      {list.status === 'failed' && (
        <p role="alert">
          {list.message}{' '}
          <button
            type="button"
            className="secondary"
            onClick={() => {
              const session = sessionRef.current;
              if (session) void loadList(session);
            }}
          >
            重试
          </button>
        </p>
      )}
      {list.status === 'ready' && list.data && list.data.length === 0 && (
        <p>当前身份没有可见的优化候选。</p>
      )}
      {list.status === 'ready' && list.data && list.data.length > 0 && (
        <ul className="runs">
          {list.data.map((candidate) => (
            <li key={candidate.id}>
              <button
                type="button"
                className="secondary"
                aria-current={candidate.id === activeId ? 'true' : undefined}
                onClick={() => openCandidate(candidate.id)}
              >
                {candidate.title} · {candidate.domains.length > 0 ? candidate.domains.join('、') : '无业务域'} ·{' '}
                {candidate.status}
                <span className="identifier">（{candidate.id}）</span>
              </button>
            </li>
          ))}
        </ul>
      )}

      <form
        onSubmit={(event) => {
          event.preventDefault();
          openCandidate(candidateIdDraft);
        }}
      >
        <div className="field">
          <label htmlFor="evolution-candidate-id">按候选 ID 打开详情</label>
          <input
            id="evolution-candidate-id"
            value={candidateIdDraft}
            onChange={(event) => setCandidateIdDraft(event.target.value)}
            placeholder="candidate id"
          />
        </div>
        <button type="submit" disabled={!connected || !candidateIdDraft.trim()}>
          打开详情
        </button>
      </form>

      <h3>候选详情</h3>
      {detail.status === 'idle' && <p>从队列或候选 ID 打开一个候选查看 Pareto、预测实测与门控。</p>}
      {detail.status === 'loading' && <p role="status">正在读取候选详情…</p>}
      {detail.status === 'failed' && <p role="alert">{detail.message}</p>}
      {detail.status === 'ready' && detail.data && (
        <>
          <CandidateDetailView candidate={detail.data} onOpenRelease={onOpenRelease} />
          <div className="actions">
            <button
              type="button"
              className="secondary"
              onClick={() => {
                const session = sessionRef.current;
                if (session && detail.data) void loadDetail(session, detail.data.id);
              }}
            >
              刷新详情
            </button>
          </div>
        </>
      )}
    </section>
  );
}
