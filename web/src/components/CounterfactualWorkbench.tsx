import { useEffect, useRef, useState } from 'react';
import {
  CounterfactualError,
  isPendingPhase,
  openCounterfactualSession,
  PHASE_TEXT,
  phaseOf,
  type CounterfactualCase,
  type CounterfactualReport,
  type CounterfactualRunSummary,
  type CounterfactualSession,
  type StartRunInput,
} from '../counterfactual';
import { describeError } from '../http';
import { CounterfactualReport as ReportView } from './CounterfactualReport';

type PanelStatus = 'idle' | 'loading' | 'ready' | 'failed';
type Panel<T> = { status: PanelStatus; data: T | null; message: string };

type SlotName = 'cases' | 'runs' | 'report' | 'action';
type Slot = { seq: number; controller: AbortController | null };

type StartState = {
  status: 'idle' | 'submitting' | 'submitted' | 'failed';
  message: string;
  attempt: StartRunInput | null;
  replayable: boolean;
};

const POLL_INTERVAL_MS = 2000;
const IDLE_START: StartState = { status: 'idle', message: '', attempt: null, replayable: false };

function idlePanel<T>(): Panel<T> {
  return { status: 'idle', data: null, message: '' };
}

function failureKind(cause: unknown): string {
  return cause instanceof CounterfactualError ? cause.kind : 'unavailable';
}

function wait(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal.aborted) {
      resolve();
      return;
    }
    const onAbort = () => {
      clearTimeout(timer);
      resolve();
    };
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    signal.addEventListener('abort', onAbort, { once: true });
  });
}

export function CounterfactualWorkbench() {
  const [draft, setDraft] = useState('');
  const [connected, setConnected] = useState(false);
  const [cases, setCases] = useState<Panel<CounterfactualCase[]>>(idlePanel);
  const [runs, setRuns] = useState<Panel<CounterfactualRunSummary[]>>(idlePanel);
  const [report, setReport] = useState<Panel<CounterfactualReport>>(idlePanel);
  const [start, setStart] = useState<StartState>(IDLE_START);
  const [receipt, setReceipt] = useState<CounterfactualRunSummary | null>(null);
  const [runIdDraft, setRunIdDraft] = useState('');
  const [pollNote, setPollNote] = useState('');

  const sessionRef = useRef<CounterfactualSession | null>(null);
  const submittingRef = useRef(false);
  const slots = useRef<Record<SlotName, Slot>>({
    cases: { seq: 0, controller: null },
    runs: { seq: 0, controller: null },
    report: { seq: 0, controller: null },
    action: { seq: 0, controller: null },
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

  // 每次请求占用一个序号：中止在途请求并让迟到响应失效，避免旧身份或旧运行覆盖当前视图。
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

  /** 身份切换或清除：撤销在途请求与轮询，并清空上一身份已加载的全部内容、草稿与回执。 */
  function resetIdentityState() {
    for (const slot of Object.values(slots.current)) {
      slot.controller?.abort();
      slot.controller = null;
      slot.seq += 1;
    }
    sessionRef.current = null;
    submittingRef.current = false;
    setCases(idlePanel);
    setRuns(idlePanel);
    setReport(idlePanel);
    setStart(IDLE_START);
    setReceipt(null);
    setRunIdDraft('');
    setPollNote('');
  }

  async function loadCases(session: CounterfactualSession) {
    const { signal, current } = begin('cases');
    setCases({ status: 'loading', data: null, message: '' });
    try {
      const list = await session.listCases(signal);
      if (!current()) return;
      setCases({ status: 'ready', data: list, message: '' });
    } catch (cause) {
      if (!current()) return;
      setCases({ status: 'failed', data: null, message: describeError(cause) });
    }
  }

  async function loadRuns(session: CounterfactualSession) {
    const { signal, current } = begin('runs');
    setRuns({ status: 'loading', data: null, message: '' });
    try {
      const list = await session.listRuns(signal);
      if (!current()) return;
      setRuns({ status: 'ready', data: list, message: '' });
    } catch (cause) {
      if (!current()) return;
      setRuns({ status: 'failed', data: null, message: describeError(cause) });
    }
  }

  /** 排队与运行中按固定间隔读回同一份报告；终态或未识别状态即停，不把未识别状态当终态继续轮询。 */
  async function followReport(
    session: CounterfactualSession,
    runId: string,
    initial: CounterfactualReport,
    signal: AbortSignal,
    current: () => boolean,
  ) {
    let latest = initial;
    while (isPendingPhase(latest.phase)) {
      await wait(POLL_INTERVAL_MS, signal);
      if (!current()) return;
      try {
        latest = await session.readRun(runId, signal);
      } catch (cause) {
        if (!current()) return;
        setPollNote(`自动刷新中断：${describeError(cause)}。可手动刷新报告。`);
        return;
      }
      if (!current()) return;
      setReport({ status: 'ready', data: latest, message: '' });
    }
    if (!current()) return;
    setPollNote(
      latest.phase === 'unknown' ? `服务端状态取值 ${latest.status} 未识别，已停止自动刷新。` : '',
    );
    void loadRuns(session);
  }

  async function openReport(runId: string) {
    const session = sessionRef.current;
    const id = runId.trim();
    if (!session || !id) return;
    const { signal, current } = begin('report');
    setReport({ status: 'loading', data: null, message: '' });
    setPollNote('');
    try {
      const first = await session.readRun(id, signal);
      if (!current()) return;
      setReport({ status: 'ready', data: first, message: '' });
      await followReport(session, id, first, signal, current);
    } catch (cause) {
      if (!current()) return;
      setReport({ status: 'failed', data: null, message: describeError(cause) });
    }
  }

  async function sendStart(attempt: StartRunInput) {
    const session = sessionRef.current;
    if (!session || submittingRef.current) return;
    submittingRef.current = true;
    const { signal, current } = begin('action');
    setStart({ status: 'submitting', message: '', attempt, replayable: false });
    try {
      const received = await session.startRun(attempt, signal);
      if (!current()) return;
      // 回执里的运行 ID 是服务端实际分配的值：原样保留，后续按它重新打开同一份报告。
      setReceipt(received);
      setStart({
        status: 'submitted',
        message: `已排入预置实验：服务端回执运行 ID ${received.id}，回执状态 ${received.status}。`,
        attempt: null,
        replayable: false,
      });
      void loadRuns(session);
      void openReport(received.id);
    } catch (cause) {
      if (!current()) return;
      const kind = failureKind(cause);
      if (kind === 'conflict') {
        // 幂等冲突时只刷新运行记录并把决定权交回用户，不自动重试，也不复用同一幂等键。
        setStart({
          status: 'failed',
          message: `${describeError(cause)} 已刷新运行记录，请确认最新状态后重新触发。`,
          attempt: null,
          replayable: false,
        });
        void loadRuns(session);
        return;
      }
      setStart({
        status: 'failed',
        message: describeError(cause),
        attempt,
        replayable: kind === 'unavailable',
      });
    } finally {
      submittingRef.current = false;
    }
  }

  function trigger(caseId: string) {
    if (!caseId) return;
    void sendStart({ caseId, idempotencyKey: crypto.randomUUID() });
  }

  function replay() {
    const attempt = start.attempt;
    if (attempt) void sendStart(attempt);
  }

  function connect(credential: string) {
    resetIdentityState();
    const session = openCounterfactualSession(credential);
    sessionRef.current = session;
    setConnected(true);
    void loadCases(session);
    void loadRuns(session);
  }

  function clearIdentity() {
    resetIdentityState();
    setConnected(false);
    setDraft('');
  }

  const activeRunId = report.data?.id ?? '';
  const submitting = start.status === 'submitting';

  return (
    <section aria-labelledby="counterfactual-heading">
      <h2 id="counterfactual-heading">归因与反事实评测</h2>
      <p>
        凭据只用于本页面向同源接口发起授权请求，不写入源码、URL 或持久化存储；可见的预置故障、能否触发、报告范围与证据引用都由服务端按身份判定。
        页面只提交已登记的 case_id，不传标准答案、Oracle 指令或门控结果；盲测只展示服务端投影的聚合值。
        报告里的空值、缺失与门控结论一律按服务端原样展示，页面不从任何数据推断放行。
      </p>

      <form
        onSubmit={(event) => {
          event.preventDefault();
          connect(draft);
        }}
      >
        <div className="field">
          <label htmlFor="counterfactual-credential">Demo 凭据</label>
          <input
            id="counterfactual-credential"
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

      <h3>预置故障</h3>
      {cases.status === 'idle' && <p>连接身份后显示当前身份可见的预置故障。</p>}
      {cases.status === 'loading' && <p role="status">正在读取预置故障…</p>}
      {cases.status === 'failed' && (
        <p role="alert">
          {cases.message}{' '}
          <button
            type="button"
            className="secondary"
            onClick={() => {
              const session = sessionRef.current;
              if (session) void loadCases(session);
            }}
          >
            重试
          </button>
        </p>
      )}
      {cases.status === 'ready' && cases.data && cases.data.length === 0 && (
        <p>当前身份没有可见的预置故障。</p>
      )}
      {cases.status === 'ready' && cases.data && cases.data.length > 0 && (
        <ul className="runs">
          {cases.data.map((item) => (
            <li key={item.id}>
              <p className="detail-title">
                {item.title}
                <span className="identifier">（{item.id}）</span>
              </p>
              <p className="status">
                业务域：{item.domains.length > 0 ? item.domains.join('、') : '服务端未提供'}；
                {item.can_run ? '当前身份可触发。' : '当前身份无权触发。'}
              </p>
              {item.can_run && (
                <button type="button" onClick={() => trigger(item.id)} disabled={submitting}>
                  触发归因与回放
                </button>
              )}
            </li>
          ))}
        </ul>
      )}

      {start.status === 'submitting' && <p role="status">正在提交到受控入口…</p>}
      {start.status === 'submitted' && <p role="status">{start.message}</p>}
      {start.status === 'failed' && (
        <p role="alert">
          {start.message}{' '}
          {start.replayable && (
            <button type="button" className="secondary" onClick={replay} disabled={submitting}>
              以同一幂等键重试
            </button>
          )}
        </p>
      )}
      {receipt && (
        <p className="status">
          后端回执运行 ID：{receipt.id}（预置故障 {receipt.case_id}，回执状态 {receipt.status}）。{' '}
          <button type="button" className="link" onClick={() => void openReport(receipt.id)}>
            重新打开该报告
          </button>
        </p>
      )}

      <h3>运行记录</h3>
      {runs.status === 'idle' && <p>连接身份后显示当前身份可读的运行记录。</p>}
      {runs.status === 'loading' && <p role="status">正在读取运行记录…</p>}
      {runs.status === 'failed' && runs.message !== cases.message && <p role="alert">{runs.message}</p>}
      {runs.status === 'ready' && runs.data && runs.data.length === 0 && (
        <p>当前身份还没有可读的运行。</p>
      )}
      {runs.status === 'ready' && runs.data && runs.data.length > 0 && (
        <ul className="runs">
          {runs.data.map((item) => (
            <li key={item.id}>
              <button
                type="button"
                className="secondary"
                aria-current={item.id === activeRunId ? 'true' : undefined}
                onClick={() => void openReport(item.id)}
              >
                {item.case_id} · {PHASE_TEXT[phaseOf(item.status)]}（{item.status}） · {item.id}
              </button>
            </li>
          ))}
        </ul>
      )}

      <form
        onSubmit={(event) => {
          event.preventDefault();
          void openReport(runIdDraft);
        }}
      >
        <div className="field">
          <label htmlFor="counterfactual-run-id">按 run_id 打开报告</label>
          <input
            id="counterfactual-run-id"
            value={runIdDraft}
            onChange={(event) => setRunIdDraft(event.target.value)}
            placeholder="run_id"
          />
        </div>
        <button type="submit" disabled={!connected || !runIdDraft.trim()}>
          打开报告
        </button>
      </form>

      <h3>报告</h3>
      {report.status === 'idle' && <p>触发一次预置故障，或从运行记录、run_id 打开一份报告。</p>}
      {report.status === 'loading' && <p role="status">正在读取报告…</p>}
      {report.status === 'failed' && <p role="alert">{report.message}</p>}
      {report.status === 'ready' && report.data && (
        <>
          <ReportView report={report.data} />
          <div className="actions">
            <button
              type="button"
              className="secondary"
              onClick={() => void openReport(report.data!.id)}
            >
              刷新报告
            </button>
          </div>
        </>
      )}
      {pollNote && <p className="status">{pollNote}</p>}
    </section>
  );
}
