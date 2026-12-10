import { useEffect, useRef, useState } from 'react';
import {
  isTerminal,
  openEvaluationSession,
  type EvaluationOption,
  type EvaluationRun,
  type EvaluationSession,
} from '../evaluations';
import { describeError } from '../http';
import { EvaluationReport, STATUS_TEXT } from './EvaluationReport';

type OptionsState = {
  status: 'idle' | 'loading' | 'ready' | 'failed';
  identityLabel: string;
  canStart: boolean;
  options: EvaluationOption[];
  message: string;
};

type RunsState = {
  status: 'idle' | 'loading' | 'ready' | 'failed';
  runs: EvaluationRun[];
  message: string;
};

type ReportState = {
  status: 'idle' | 'loading' | 'ready' | 'failed';
  run: EvaluationRun | null;
  message: string;
};

type StreamState = {
  status: 'idle' | 'watching' | 'terminal' | 'interrupted' | 'failed';
  message: string;
};

type StartState = { status: 'idle' | 'submitting' | 'failed'; message: string };

const IDLE_OPTIONS: OptionsState = {
  status: 'idle',
  identityLabel: '',
  canStart: false,
  options: [],
  message: '',
};
const IDLE_RUNS: RunsState = { status: 'idle', runs: [], message: '' };
const IDLE_REPORT: ReportState = { status: 'idle', run: null, message: '' };
const IDLE_STREAM: StreamState = { status: 'idle', message: '' };
const IDLE_START: StartState = { status: 'idle', message: '' };

const STREAM_TEXT: Record<StreamState['status'], string> = {
  idle: '尚未订阅进度流。',
  watching: '正在接收服务端进度…',
  terminal: '运行已到终态，事件流结束。',
  interrupted: '事件流已断开。',
  failed: '事件流不可用。',
};

export function EvaluationWorkbench() {
  const [draft, setDraft] = useState('');
  const [connected, setConnected] = useState(false);
  const [options, setOptions] = useState<OptionsState>(IDLE_OPTIONS);
  const [runs, setRuns] = useState<RunsState>(IDLE_RUNS);
  const [report, setReport] = useState<ReportState>(IDLE_REPORT);
  const [stream, setStream] = useState<StreamState>(IDLE_STREAM);
  const [start, setStart] = useState<StartState>(IDLE_START);
  const [selectedOptionId, setSelectedOptionId] = useState('');
  const [runIdDraft, setRunIdDraft] = useState('');

  const sessionRef = useRef<EvaluationSession | null>(null);
  const scopeRef = useRef<AbortController | null>(null);
  const watchRef = useRef<AbortController | null>(null);
  const submittingRef = useRef(false);

  useEffect(
    () => () => {
      scopeRef.current?.abort();
      watchRef.current?.abort();
    },
    [],
  );

  function resetIdentityState() {
    scopeRef.current?.abort();
    watchRef.current?.abort();
    scopeRef.current = null;
    watchRef.current = null;
    sessionRef.current = null;
    submittingRef.current = false;
    setOptions(IDLE_OPTIONS);
    setRuns(IDLE_RUNS);
    setReport(IDLE_REPORT);
    setStream(IDLE_STREAM);
    setStart(IDLE_START);
    setSelectedOptionId('');
    setRunIdDraft('');
  }

  async function loadOptions(session: EvaluationSession, signal: AbortSignal) {
    setOptions({ ...IDLE_OPTIONS, status: 'loading' });
    try {
      const result = await session.readOptions(signal);
      if (signal.aborted) return;
      setOptions({
        status: 'ready',
        identityLabel: result.identity.label,
        canStart: result.can_start,
        options: result.options,
        message: '',
      });
      setSelectedOptionId(result.options[0]?.id ?? '');
    } catch (cause) {
      if (signal.aborted) return;
      setOptions({ ...IDLE_OPTIONS, status: 'failed', message: describeError(cause) });
    }
  }

  async function loadRuns(session: EvaluationSession, signal: AbortSignal) {
    setRuns({ ...IDLE_RUNS, status: 'loading' });
    try {
      const list = await session.listRuns(signal);
      if (signal.aborted) return;
      setRuns({ status: 'ready', runs: list, message: '' });
    } catch (cause) {
      if (signal.aborted) return;
      setRuns({ ...IDLE_RUNS, status: 'failed', message: describeError(cause) });
    }
  }

  function refreshRuns() {
    const session = sessionRef.current;
    const signal = scopeRef.current?.signal;
    if (session && signal) void loadRuns(session, signal);
  }

  function retryIdentity() {
    const session = sessionRef.current;
    const signal = scopeRef.current?.signal;
    if (!session || !signal) return;
    void loadOptions(session, signal);
    if (runs.status === 'failed') void loadRuns(session, signal);
  }

  function connect(credential: string) {
    resetIdentityState();
    const session = openEvaluationSession(credential);
    const controller = new AbortController();
    sessionRef.current = session;
    scopeRef.current = controller;
    setConnected(true);
    void loadOptions(session, controller.signal);
    void loadRuns(session, controller.signal);
  }

  function clearIdentity() {
    resetIdentityState();
    setConnected(false);
    setDraft('');
  }

  async function follow(session: EvaluationSession, run: EvaluationRun, signal: AbortSignal) {
    setStream({ status: 'watching', message: '' });
    const outcome = await session.watchRun(
      run.id,
      (next) => {
        if (signal.aborted) return;
        setReport({ status: 'ready', run: next, message: '' });
      },
      signal,
    );
    if (signal.aborted || outcome.status === 'cancelled') return;

    if (outcome.status === 'terminal') {
      setReport({ status: 'ready', run: outcome.run, message: '' });
      setStream({ status: 'terminal', message: '' });
      refreshRuns();
      return;
    }

    if (outcome.status === 'failed') {
      setStream({ status: 'failed', message: outcome.error.message });
      return;
    }

    if (outcome.last) setReport({ status: 'ready', run: outcome.last, message: '' });
    setStream({ status: 'interrupted', message: '事件流在终态之前结束，正在读回最新状态…' });
    try {
      const latest = await session.readRun(run.id, signal);
      if (signal.aborted) return;
      setReport({ status: 'ready', run: latest, message: '' });
      setStream(
        isTerminal(latest.status)
          ? { status: 'terminal', message: '' }
          : { status: 'interrupted', message: '事件流已断开，可重新连接继续接收进度。' },
      );
      refreshRuns();
    } catch (cause) {
      if (signal.aborted) return;
      setStream({ status: 'failed', message: describeError(cause) });
    }
  }

  async function openReport(runId: string) {
    const session = sessionRef.current;
    if (!session || !runId) return;
    watchRef.current?.abort();
    const controller = new AbortController();
    watchRef.current = controller;
    setReport({ status: 'loading', run: null, message: '' });
    setStream(IDLE_STREAM);
    try {
      const run = await session.readRun(runId, controller.signal);
      if (controller.signal.aborted) return;
      setReport({ status: 'ready', run, message: '' });
      if (isTerminal(run.status)) {
        setStream({ status: 'terminal', message: '' });
        return;
      }
      await follow(session, run, controller.signal);
    } catch (cause) {
      if (controller.signal.aborted) return;
      setReport({ status: 'failed', run: null, message: describeError(cause) });
    }
  }

  async function startRun(optionId: string) {
    const session = sessionRef.current;
    const scope = scopeRef.current;
    if (!session || !scope || !optionId || submittingRef.current) return;
    submittingRef.current = true;
    watchRef.current?.abort();
    watchRef.current = null;
    setStart({ status: 'submitting', message: '' });
    setReport(IDLE_REPORT);
    setStream(IDLE_STREAM);
    try {
      const run = await session.startRun(optionId, scope.signal);
      if (scope.signal.aborted) return;
      setStart(IDLE_START);
      setReport({ status: 'ready', run, message: '' });
      refreshRuns();
      if (isTerminal(run.status)) {
        setStream({ status: 'terminal', message: '' });
        return;
      }
      const controller = new AbortController();
      watchRef.current = controller;
      void follow(session, run, controller.signal);
    } catch (cause) {
      if (scope.signal.aborted) return;
      setStart({ status: 'failed', message: describeError(cause) });
    } finally {
      submittingRef.current = false;
    }
  }

  const activeRunId = report.run?.id ?? '';

  return (
    <section aria-labelledby="evaluation-heading">
      <h2 id="evaluation-heading">评测回放</h2>
      <p>
        凭据只用于本页面向同源评测接口发起授权请求，不写入源码、URL 或持久化存储；权限、选项与报告都由服务端按身份判定。
      </p>

      <form
        onSubmit={(event) => {
          event.preventDefault();
          connect(draft);
        }}
      >
        <div className="field">
          <label htmlFor="credential">Demo 凭据</label>
          <input
            id="credential"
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

      {options.status === 'loading' && <p role="status">正在读取授权范围内的评测选项…</p>}
      {options.status === 'failed' && (
        <p role="alert">
          {options.message}{' '}
          <button type="button" className="secondary" onClick={retryIdentity}>
            重试
          </button>
        </p>
      )}
      {options.status === 'ready' && (
        <>
          <p>
            当前身份：{options.identityLabel}；{options.canStart ? '可启动评测' : '只读，无权启动评测'}
          </p>
          {options.options.length === 0 ? (
            <p>服务端未向当前身份提供评测选项。</p>
          ) : (
            <form
              onSubmit={(event) => {
                event.preventDefault();
                void startRun(selectedOptionId);
              }}
            >
              <div className="field">
                <label htmlFor="option">评测入口</label>
                <select
                  id="option"
                  value={selectedOptionId}
                  onChange={(event) => setSelectedOptionId(event.target.value)}
                >
                  {options.options.map((option) => (
                    <option key={option.id} value={option.id}>
                      {option.label}（{option.mode === 'smoke' ? '冒烟' : '全量'}，{option.question_count} 题）
                    </option>
                  ))}
                </select>
              </div>
              <button
                type="submit"
                disabled={!options.canStart || !selectedOptionId || start.status === 'submitting'}
              >
                {start.status === 'submitting' ? '启动中…' : '启动评测'}
              </button>
            </form>
          )}
        </>
      )}
      {start.status === 'failed' && <p role="alert">{start.message}</p>}

      <h3>历史运行</h3>
      {runs.status === 'idle' && <p>连接身份后显示当前身份可读的运行记录。</p>}
      {runs.status === 'loading' && <p role="status">正在读取运行记录…</p>}
      {runs.status === 'failed' && runs.message !== options.message && (
        <p role="alert">{runs.message}</p>
      )}
      {runs.status === 'ready' && runs.runs.length === 0 && <p>当前身份还没有可读的评测运行。</p>}
      {runs.status === 'ready' && runs.runs.length > 0 && (
        <ul className="runs">
          {runs.runs.map((run) => (
            <li key={run.id}>
              <button
                type="button"
                className="secondary"
                aria-current={run.id === activeRunId ? 'true' : undefined}
                onClick={() => void openReport(run.id)}
              >
                {run.option_id} · {STATUS_TEXT[run.status]} · {run.progress.completed}/
                {run.progress.total} · {run.id}
              </button>
            </li>
          ))}
        </ul>
      )}

      <form
        onSubmit={(event) => {
          event.preventDefault();
          void openReport(runIdDraft.trim());
        }}
      >
        <div className="field">
          <label htmlFor="run-id">按 run_id 打开报告</label>
          <input
            id="run-id"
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
      {report.status === 'idle' && <p>选择一次运行查看服务端生成的报告。</p>}
      {report.status === 'loading' && <p role="status">正在读取报告…</p>}
      {report.status === 'failed' && <p role="alert">{report.message}</p>}
      {report.status === 'ready' && report.run && <EvaluationReport run={report.run} />}

      {stream.status === 'failed' ? (
        <p role="alert">{stream.message}</p>
      ) : (
        <p role="status" className="status">
          {stream.message || STREAM_TEXT[stream.status]}
        </p>
      )}
      {stream.status === 'interrupted' && report.run && !isTerminal(report.run.status) && (
        <button type="button" className="secondary" onClick={() => void openReport(report.run!.id)}>
          重新连接
        </button>
      )}
    </section>
  );
}
