import { useEffect, useRef, useState } from 'react';
import {
  fetchDemoQuestions,
  fetchDemoTrace,
  fetchPersistedTrace,
  streamRun,
  type DemoQuestion,
  type RunFrame,
  type RunOutcome,
  type SemanticEvent,
  type TraceEnvelope,
  type Trajectory,
} from './api';
import { CounterfactualWorkbench } from './components/CounterfactualWorkbench';
import { EventTimeline } from './components/EventTimeline';
import { EvaluationWorkbench } from './components/EvaluationWorkbench';
import { EvolutionWorkbench } from './components/EvolutionWorkbench';
import { ExperienceWorkbench } from './components/ExperienceWorkbench';
import { GovernanceWorkbench } from './components/GovernanceWorkbench';
import { OntologyWorkbench } from './components/OntologyWorkbench';
import { ReleaseWorkbench } from './components/ReleaseWorkbench';
import { RunNarrative } from './components/RunNarrative';
import { SchedulerWorkbench } from './components/SchedulerWorkbench';
import { VersionAnchors } from './components/VersionAnchors';
import { describeError } from './http';

type RunStatus = 'idle' | 'submitting' | 'streaming' | 'completed' | 'failed' | 'cancelled';

type RunState = {
  status: RunStatus;
  questionId: string;
  envelope: TraceEnvelope | null;
  text: string;
  events: SemanticEvent[];
  traceId: string;
  message: string;
};

type StoredState = {
  status: 'idle' | 'loading' | 'loaded' | 'failed';
  label: string;
  trajectory: Trajectory | null;
  message: string;
  identityBound: boolean;
};

const EMPTY_RUN: RunState = {
  status: 'idle',
  questionId: '',
  envelope: null,
  text: '',
  events: [],
  traceId: '',
  message: '',
};

const EMPTY_STORED: StoredState = {
  status: 'idle',
  label: '',
  trajectory: null,
  message: '',
  identityBound: false,
};

const RUN_STATUS_TEXT: Record<RunStatus, string> = {
  idle: '尚未提交运行。',
  submitting: '正在提交运行请求…',
  streaming: '正在接收流式回复与语义事件…',
  completed: '运行完成，轨迹已持久化。',
  failed: '运行失败。',
  cancelled: '运行已取消。',
};

function reduceRun(state: RunState, frame: RunFrame): RunState {
  switch (frame.type) {
    case 'started':
      return {
        ...state,
        status: 'streaming',
        envelope: frame.envelope,
        traceId: frame.envelope.trace_id ?? state.traceId,
      };
    case 'text_delta':
      return { ...state, text: state.text + frame.text };
    case 'semantic_event':
      return { ...state, events: [...state.events, frame.event] };
    case 'done':
      return { ...state, status: 'completed', traceId: frame.traceId || state.traceId };
    case 'run_error':
      return {
        ...state,
        status: 'failed',
        message: frame.message,
        traceId: frame.traceId ?? state.traceId,
      };
  }
}

function settleRun(state: RunState, outcome: RunOutcome): RunState {
  if (outcome.status === 'completed') {
    return { ...state, status: 'completed', traceId: outcome.traceId || state.traceId };
  }
  if (outcome.status === 'cancelled') return { ...state, status: 'cancelled' };
  return {
    ...state,
    status: 'failed',
    message: outcome.message,
    traceId: outcome.traceId ?? state.traceId,
  };
}

export default function App() {
  const [view, setView] = useState<
    | 'trajectory'
    | 'evaluation'
    | 'ontology'
    | 'governance'
    | 'experience'
    | 'evolution'
    | 'releases'
    | 'counterfactual'
    | 'scheduler'
  >('trajectory');
  const [releaseFocus, setReleaseFocus] = useState('');
  const [questions, setQuestions] = useState<DemoQuestion[]>([]);
  const [questionsStatus, setQuestionsStatus] = useState<'loading' | 'ready' | 'failed'>('loading');
  const [questionsMessage, setQuestionsMessage] = useState('');
  const [questionsAttempt, setQuestionsAttempt] = useState(0);
  const [selectedId, setSelectedId] = useState('');
  const [run, setRun] = useState<RunState>(EMPTY_RUN);
  const [stored, setStored] = useState<StoredState>(EMPTY_STORED);
  const [traceInput, setTraceInput] = useState('');
  const runController = useRef<AbortController | null>(null);
  const storedController = useRef<AbortController | null>(null);
  const lastStoredLoad = useRef<{
    label: string;
    load: (signal: AbortSignal) => Promise<Trajectory>;
    identityBound: boolean;
  } | null>(null);

  useEffect(() => {
    const controller = new AbortController();
    setQuestionsStatus('loading');
    fetchDemoQuestions(controller.signal)
      .then((list) => {
        setQuestions(list);
        setQuestionsStatus('ready');
        setQuestionsMessage('');
        setSelectedId((current) => current || (list[0]?.id ?? ''));
      })
      .catch((cause: unknown) => {
        if (controller.signal.aborted) return;
        setQuestionsStatus('failed');
        setQuestionsMessage(describeError(cause));
      });
    return () => controller.abort();
  }, [questionsAttempt]);

  useEffect(
    () => () => {
      runController.current?.abort();
      storedController.current?.abort();
    },
    [],
  );

  const running = run.status === 'submitting' || run.status === 'streaming';
  const submittedPrompt = questions.find((question) => question.id === run.questionId)?.prompt;

  async function submit(questionId: string) {
    if (!questionId || runController.current) return;
    const controller = new AbortController();
    runController.current = controller;
    setRun({ ...EMPTY_RUN, status: 'submitting', questionId });
    const outcome = await streamRun(
      questionId,
      (frame) => setRun((current) => reduceRun(current, frame)),
      controller.signal,
    );
    runController.current = null;
    setRun((current) => settleRun(current, outcome));
  }

  function stopRun() {
    runController.current?.abort();
  }

  async function openTrajectory(
    label: string,
    load: (signal: AbortSignal) => Promise<Trajectory>,
    identityBound = false,
  ) {
    storedController.current?.abort();
    const controller = new AbortController();
    storedController.current = controller;
    lastStoredLoad.current = { label, load, identityBound };
    setStored({ status: 'loading', label, trajectory: null, message: '', identityBound });
    try {
      const trajectory = await load(controller.signal);
      if (controller.signal.aborted) return;
      setStored({ status: 'loaded', label, trajectory, message: '', identityBound });
    } catch (cause) {
      if (controller.signal.aborted) return;
      setStored({ status: 'failed', label, trajectory: null, message: describeError(cause), identityBound });
    }
  }

  function retryStored() {
    const last = lastStoredLoad.current;
    if (last) void openTrajectory(last.label, last.load, last.identityBound);
  }

  /** 身份切换或清除：撤销受限回放请求，并让该身份已加载的受限轨迹与重试入口一起失效。 */
  function resetIdentityBoundTrajectory() {
    if (!lastStoredLoad.current?.identityBound) return;
    storedController.current?.abort();
    storedController.current = null;
    lastStoredLoad.current = null;
    setStored(EMPTY_STORED);
    setTraceInput('');
  }

  function searchTrace(traceId: string) {
    const id = traceId.trim();
    if (!id) return;
    void openTrajectory(`持久化轨迹 ${id}`, (signal) => fetchPersistedTrace(id, signal));
  }

  function openTraceFromExperience(traceId: string, load: (signal: AbortSignal) => Promise<Trajectory>) {
    setView('trajectory');
    setTraceInput(traceId);
    void openTrajectory(`经验证据轨迹 ${traceId}`, load, true);
  }

  /** 候选详情里的发布包跳到版本中心；是否可读仍由服务端按版本中心当前身份判定。 */
  function openReleaseFromCandidate(releaseId: string) {
    setReleaseFocus(releaseId);
    setView('releases');
  }

  return (
    <main>
      <header>
        <h1>Agent Ontology RSI</h1>
        <p>提交服务端 Demo 问题，查看流式回复、语义事件、版本锚点与持久化轨迹。</p>
        <nav aria-label="工作台视图">
          <button
            type="button"
            aria-current={view === 'trajectory' ? 'page' : undefined}
            onClick={() => setView('trajectory')}
          >
            轨迹工作台
          </button>
          <button
            type="button"
            aria-current={view === 'evaluation' ? 'page' : undefined}
            onClick={() => setView('evaluation')}
          >
            评测工作台
          </button>
          <button
            type="button"
            aria-current={view === 'ontology' ? 'page' : undefined}
            onClick={() => setView('ontology')}
          >
            本体工作台
          </button>
          <button
            type="button"
            aria-current={view === 'governance' ? 'page' : undefined}
            onClick={() => setView('governance')}
          >
            治理工作台
          </button>
          <button
            type="button"
            aria-current={view === 'experience' ? 'page' : undefined}
            onClick={() => setView('experience')}
          >
            经验浏览
          </button>
          <button
            type="button"
            aria-current={view === 'evolution' ? 'page' : undefined}
            onClick={() => setView('evolution')}
          >
            优化候选
          </button>
          <button
            type="button"
            aria-current={view === 'releases' ? 'page' : undefined}
            onClick={() => setView('releases')}
          >
            版本中心
          </button>
          <button
            type="button"
            aria-current={view === 'counterfactual' ? 'page' : undefined}
            onClick={() => setView('counterfactual')}
          >
            归因与反事实
          </button>
          <button
            type="button"
            aria-current={view === 'scheduler' ? 'page' : undefined}
            onClick={() => setView('scheduler')}
          >
            调度与四域演示
          </button>
        </nav>
      </header>

      {view === 'evaluation' && <EvaluationWorkbench />}
      {view === 'ontology' && <OntologyWorkbench />}
      {view === 'governance' && <GovernanceWorkbench />}
      {view === 'evolution' && <EvolutionWorkbench onOpenRelease={openReleaseFromCandidate} />}
      {view === 'releases' && <ReleaseWorkbench focusReleaseId={releaseFocus} />}
      {view === 'counterfactual' && <CounterfactualWorkbench />}
      {view === 'scheduler' && <SchedulerWorkbench />}
      {/* 经验身份必须活过"详情 → 轨迹工作台 → 返回"的往返，否则已加载的受限轨迹无从撤销。 */}
      <ExperienceWorkbench
        hidden={view !== 'experience'}
        onOpenTrace={openTraceFromExperience}
        onIdentityReset={resetIdentityBoundTrajectory}
      />

      <section aria-labelledby="run-heading" hidden={view !== 'trajectory'}>
        <h2 id="run-heading">运行 Demo 问题</h2>

        {questionsStatus === 'loading' && <p role="status">正在加载 Demo 问题…</p>}

        {questionsStatus === 'failed' && (
          <p role="alert">
            {questionsMessage}{' '}
            <button type="button" onClick={() => setQuestionsAttempt((attempt) => attempt + 1)}>
              重新加载
            </button>
          </p>
        )}

        {questionsStatus === 'ready' && questions.length === 0 && <p>服务端未提供 Demo 问题。</p>}

        {questionsStatus === 'ready' && questions.length > 0 && (
          <form
            onSubmit={(event) => {
              event.preventDefault();
              void submit(selectedId);
            }}
          >
            <div className="field">
              <label htmlFor="question">Demo 问题</label>
              <select
                id="question"
                value={selectedId}
                onChange={(event) => setSelectedId(event.target.value)}
              >
                {questions.map((question) => (
                  <option key={question.id} value={question.id}>
                    {question.prompt}
                  </option>
                ))}
              </select>
            </div>
            <button type="submit" disabled={running || !selectedId}>
              {running ? '运行中…' : '提交运行'}
            </button>
            {running && (
              <button type="button" className="secondary" onClick={stopRun}>
                停止
              </button>
            )}
          </form>
        )}

        <p role="status" className="status">
          {RUN_STATUS_TEXT[run.status]}
        </p>

        {run.status === 'failed' && (
          <p role="alert">
            {run.message}{' '}
            <button type="button" onClick={() => void submit(run.questionId)} disabled={running}>
              重试
            </button>
          </p>
        )}
      </section>

      {run.status !== 'idle' && (
        <section aria-labelledby="session-heading" aria-busy={running} hidden={view !== 'trajectory'}>
          <h2 id="session-heading">当前会话</h2>
          <p>问题：{submittedPrompt ?? run.questionId}</p>

          <h3>版本锚点</h3>
          {run.envelope ? <VersionAnchors envelope={run.envelope} /> : <p>等待 started 帧…</p>}

          <h3>流式回复</h3>
          <pre className="reply" aria-live="polite">
            {run.text || (running ? '等待首个文本增量…' : '本次运行没有文本增量。')}
          </pre>

          <h3>语义事件</h3>
          <RunNarrative events={run.events} />
          <h4>事件原始载荷</h4>
          <EventTimeline events={run.events} />

          {run.traceId && (
            <p>
              <button type="button" className="secondary" onClick={() => searchTrace(run.traceId)}>
                按 trace_id 检索持久化轨迹
              </button>
            </p>
          )}
        </section>
      )}

      <section aria-labelledby="stored-heading" hidden={view !== 'trajectory'}>
        <h2 id="stored-heading">轨迹检索</h2>
        <form
          onSubmit={(event) => {
            event.preventDefault();
            searchTrace(traceInput);
          }}
        >
          <div className="field">
            <label htmlFor="trace-id">Trace ID</label>
            <input
              id="trace-id"
              value={traceInput}
              onChange={(event) => setTraceInput(event.target.value)}
              placeholder="32 位十六进制 trace_id"
            />
          </div>
          <button type="submit" disabled={!traceInput.trim() || stored.status === 'loading'}>
            检索
          </button>
          <button
            type="button"
            className="secondary"
            onClick={() =>
              void openTrajectory('演示轨迹', (signal) => fetchDemoTrace(signal))
            }
            disabled={stored.status === 'loading'}
          >
            查看演示轨迹
          </button>
        </form>

        {stored.status === 'idle' && <p>输入 trace_id 检索已持久化轨迹，或查看现有演示轨迹。</p>}
        {stored.status === 'loading' && <p role="status">正在读取轨迹…</p>}
        {stored.status === 'failed' && (
          <p role="alert">
            {stored.message}{' '}
            <button type="button" className="secondary" onClick={retryStored}>
              重试
            </button>
          </p>
        )}
        {stored.status === 'loaded' && stored.trajectory && (
          <>
            <h3>{stored.label}</h3>
            <VersionAnchors envelope={stored.trajectory.envelope} />
            <h3>语义事件</h3>
            <RunNarrative events={stored.trajectory.events} />
            <h4>事件原始载荷</h4>
            <EventTimeline events={stored.trajectory.events} />
          </>
        )}
      </section>
    </main>
  );
}
