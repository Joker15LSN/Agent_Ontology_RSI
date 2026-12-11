import { useEffect, useRef, useState } from 'react';
import {
  GovernanceError,
  openGovernanceSession,
  type DecisionAction,
  type DecisionInput,
  type GovernanceSession,
  type IssueDetail,
  type IssueSummary,
} from '../governance';
import { describeError } from '../http';
import { GovernanceDetail, STATE_TEXT, TIER_TEXT } from './GovernanceDetail';

type PanelStatus = 'idle' | 'loading' | 'ready' | 'failed';
type Panel<T> = { status: PanelStatus; data: T | null; message: string };

type DecisionStatus = 'idle' | 'submitting' | 'succeeded' | 'conflict' | 'failed';

type DecisionState = {
  status: DecisionStatus;
  message: string;
  attempt: DecisionInput | null;
  replayable: boolean;
};

type SlotName = 'queue' | 'detail' | 'decision';
type Slot = { seq: number; controller: AbortController | null };

const IDLE_DECISION: DecisionState = {
  status: 'idle',
  message: '',
  attempt: null,
  replayable: false,
};

function idlePanel<T>(): Panel<T> {
  return { status: 'idle', data: null, message: '' };
}

function failureKind(cause: unknown): string {
  return cause instanceof GovernanceError ? cause.kind : 'unavailable';
}

export function GovernanceWorkbench() {
  const [draft, setDraft] = useState('');
  const [connected, setConnected] = useState(false);
  const [queue, setQueue] = useState<Panel<IssueSummary[]>>(idlePanel);
  const [detail, setDetail] = useState<Panel<IssueDetail>>(idlePanel);
  const [decision, setDecision] = useState<DecisionState>(IDLE_DECISION);
  const [reason, setReason] = useState('');
  const [inputMessage, setInputMessage] = useState('');
  const [issueIdDraft, setIssueIdDraft] = useState('');

  const sessionRef = useRef<GovernanceSession | null>(null);
  const slots = useRef<Record<SlotName, Slot>>({
    queue: { seq: 0, controller: null },
    detail: { seq: 0, controller: null },
    decision: { seq: 0, controller: null },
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

  // 每次请求占用一个序号：中止在途请求并让迟到响应失效，避免旧身份或旧版本覆盖当前视图。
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
    for (const slot of Object.values(slots.current)) {
      slot.controller?.abort();
      slot.controller = null;
      slot.seq += 1;
    }
    sessionRef.current = null;
    setQueue(idlePanel);
    setDetail(idlePanel);
    setDecision(IDLE_DECISION);
    setReason('');
    setInputMessage('');
    setIssueIdDraft('');
  }

  async function loadQueue(session: GovernanceSession) {
    const { signal, current } = begin('queue');
    setQueue({ status: 'loading', data: null, message: '' });
    try {
      const issues = await session.listIssues(signal);
      if (!current()) return;
      setQueue({ status: 'ready', data: issues, message: '' });
    } catch (cause) {
      if (!current()) return;
      setQueue({ status: 'failed', data: null, message: describeError(cause) });
    }
  }

  async function loadDetail(session: GovernanceSession, issueId: string) {
    const { signal, current } = begin('detail');
    setDetail({ status: 'loading', data: null, message: '' });
    try {
      const issue = await session.readIssue(issueId, signal);
      if (!current()) return;
      setDetail({ status: 'ready', data: issue, message: '' });
    } catch (cause) {
      if (!current()) return;
      setDetail({ status: 'failed', data: null, message: describeError(cause) });
    }
  }

  function openIssue(issueId: string) {
    const session = sessionRef.current;
    const id = issueId.trim();
    if (!session || !id) return;
    setDecision(IDLE_DECISION);
    setInputMessage('');
    void loadDetail(session, id);
  }

  function refreshDetail() {
    const session = sessionRef.current;
    const id = detail.data?.id ?? issueIdDraft.trim();
    if (!session || !id) return;
    void loadDetail(session, id);
    void loadQueue(session);
  }

  async function send(session: GovernanceSession, attempt: DecisionInput) {
    const { signal, current } = begin('decision');
    setDecision({ status: 'submitting', message: '', attempt, replayable: false });
    try {
      const updated = await session.submitDecision(attempt, signal);
      if (!current()) return;
      setDetail({ status: 'ready', data: updated, message: '' });
      setDecision({
        status: 'succeeded',
        message: `审批已提交：服务端返回阶段 ${updated.state}（${STATE_TEXT[updated.state]}），状态版本 ${updated.revision}。`,
        attempt: null,
        replayable: false,
      });
      setReason('');
      void loadQueue(session);
    } catch (cause) {
      if (!current()) return;
      const kind = failureKind(cause);
      if (kind === 'conflict') {
        // 冲突时只刷新详情并把决定权交回用户，不自动重试，也不复用同一幂等键。
        setDecision({
          status: 'conflict',
          message: `${describeError(cause)} 已刷新详情，请确认最新阶段与状态版本后重新提交。`,
          attempt: null,
          replayable: false,
        });
        void loadDetail(session, attempt.issueId);
        void loadQueue(session);
        return;
      }
      setDecision({
        status: 'failed',
        message: describeError(cause),
        attempt,
        replayable: kind === 'unavailable',
      });
    }
  }

  function submit(action: DecisionAction) {
    const session = sessionRef.current;
    const issue = detail.data;
    if (!session || !issue) return;
    const trimmed = reason.trim();
    if (!trimmed) {
      setInputMessage('请填写审批理由后再提交。');
      return;
    }
    setInputMessage('');
    void send(session, {
      issueId: issue.id,
      decision: action,
      reason: trimmed,
      expectedRevision: issue.revision,
      idempotencyKey: crypto.randomUUID(),
    });
  }

  function replay() {
    const session = sessionRef.current;
    const attempt = decision.attempt;
    if (!session || !attempt) return;
    void send(session, attempt);
  }

  function connect(credential: string) {
    resetIdentityState();
    const session = openGovernanceSession(credential);
    sessionRef.current = session;
    setConnected(true);
    void loadQueue(session);
  }

  function clearIdentity() {
    resetIdentityState();
    setConnected(false);
    setDraft('');
  }

  const activeId = detail.data?.id ?? '';
  const allowed = detail.data?.allowed_actions ?? [];
  const submitting = decision.status === 'submitting';

  return (
    <section aria-labelledby="governance-heading">
      <h2 id="governance-heading">本体候选与审批</h2>
      <p>
        凭据只用于本页面向同源治理接口发起授权请求，不写入源码、URL 或持久化存储；可见队列、候选内容与可执行动作都由服务端按身份判定。
      </p>

      <form
        onSubmit={(event) => {
          event.preventDefault();
          connect(draft);
        }}
      >
        <div className="field">
          <label htmlFor="governance-credential">Demo 凭据</label>
          <input
            id="governance-credential"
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

      <h3>工单队列</h3>
      {queue.status === 'idle' && <p>连接身份后显示当前身份可见的治理工单。</p>}
      {queue.status === 'loading' && <p role="status">正在读取工单队列…</p>}
      {queue.status === 'failed' && (
        <p role="alert">
          {queue.message}{' '}
          <button
            type="button"
            className="secondary"
            onClick={() => {
              const session = sessionRef.current;
              if (session) void loadQueue(session);
            }}
          >
            重试
          </button>
        </p>
      )}
      {queue.status === 'ready' && queue.data && queue.data.length === 0 && (
        <p>当前身份没有可见的治理工单。</p>
      )}
      {queue.status === 'ready' && queue.data && queue.data.length > 0 && (
        <ul className="runs">
          {queue.data.map((issue) => (
            <li key={issue.id}>
              <button
                type="button"
                className="secondary"
                aria-current={issue.id === activeId ? 'true' : undefined}
                onClick={() => openIssue(issue.id)}
              >
                {issue.title} · {issue.domain} · {issue.state}（{STATE_TEXT[issue.state]}） ·{' '}
                {TIER_TEXT[issue.governance_tier]} · 版本 {issue.revision}
                <span className="identifier">（{issue.id}）</span>
              </button>
            </li>
          ))}
        </ul>
      )}

      <form
        onSubmit={(event) => {
          event.preventDefault();
          openIssue(issueIdDraft);
        }}
      >
        <div className="field">
          <label htmlFor="governance-issue-id">按工单 ID 打开详情</label>
          <input
            id="governance-issue-id"
            value={issueIdDraft}
            onChange={(event) => setIssueIdDraft(event.target.value)}
            placeholder="issue id"
          />
        </div>
        <button type="submit" disabled={!connected || !issueIdDraft.trim()}>
          打开详情
        </button>
      </form>

      <h3>工单详情</h3>
      {detail.status === 'idle' && <p>从队列或工单 ID 打开一张工单查看候选与审批。</p>}
      {detail.status === 'loading' && <p role="status">正在读取工单详情…</p>}
      {detail.status === 'failed' && <p role="alert">{detail.message}</p>}
      {detail.status === 'ready' && detail.data && (
        <>
          <GovernanceDetail issue={detail.data} />

          <h4>审批</h4>
          <p className="status">
            服务端授权动作：{allowed.length > 0 ? allowed.join('、') : '无（当前身份不可审批该工单）'}。
          </p>
          <div className="field">
            <label htmlFor="governance-reason">审批理由</label>
            <textarea
              id="governance-reason"
              value={reason}
              onChange={(event) => setReason(event.target.value)}
              rows={3}
            />
          </div>
          {inputMessage && <p role="alert">{inputMessage}</p>}
          <div className="actions">
            <button
              type="button"
              onClick={() => submit('approve')}
              disabled={!allowed.includes('approve') || submitting}
            >
              通过
            </button>
            <button
              type="button"
              className="secondary"
              onClick={() => submit('reject')}
              disabled={!allowed.includes('reject') || submitting}
            >
              驳回
            </button>
            <button
              type="button"
              className="secondary"
              onClick={refreshDetail}
              disabled={submitting}
            >
              刷新详情
            </button>
          </div>
        </>
      )}

      {decision.status === 'submitting' && <p role="status">正在提交审批…</p>}
      {decision.status === 'succeeded' && <p role="status">{decision.message}</p>}
      {decision.status === 'conflict' && <p role="alert">{decision.message}</p>}
      {decision.status === 'failed' && (
        <p role="alert">
          {decision.message}{' '}
          {decision.replayable && (
            <button type="button" className="secondary" onClick={replay} disabled={submitting}>
              以同一幂等键重试
            </button>
          )}
        </p>
      )}
    </section>
  );
}
