import { useEffect, useRef, useState } from 'react';
import { describeError } from '../http';
import {
  isReleaseAction,
  openReleaseSession,
  ReleaseError,
  type DecisionInput,
  type ReleaseDetail,
  type ReleaseSession,
  type ReleaseSummary,
  type RolloutInput,
} from '../releases';
import { ReleaseDetail as ReleaseDetailView } from './ReleaseDetail';

type PanelStatus = 'idle' | 'loading' | 'ready' | 'failed';
type Panel<T> = { status: PanelStatus; data: T | null; message: string };

type SlotName = 'list' | 'detail' | 'action';
type Slot = { seq: number; controller: AbortController | null };

type PendingAction =
  | { kind: 'decision'; input: DecisionInput }
  | { kind: 'rollout'; input: RolloutInput };

type ActionStatus = 'idle' | 'submitting' | 'succeeded' | 'conflict' | 'failed';
type ActionState = {
  status: ActionStatus;
  message: string;
  attempt: PendingAction | null;
  replayable: boolean;
};

const IDLE_ACTION: ActionState = {
  status: 'idle',
  message: '',
  attempt: null,
  replayable: false,
};

function idlePanel<T>(): Panel<T> {
  return { status: 'idle', data: null, message: '' };
}

function failureKind(cause: unknown): string {
  return cause instanceof ReleaseError ? cause.kind : 'unavailable';
}

function parseWeight(raw: string): number | null {
  const trimmed = raw.trim();
  if (!/^\d+$/.test(trimmed)) return null;
  const value = Number(trimmed);
  return value >= 0 && value <= 100 ? value : null;
}

/** 重放成功与首次成功的措辞分开：服务端已判定这次提交是同键重放，状态没有被再次修改。 */
function outcomeMessage(kind: PendingAction['kind'], release: ReleaseDetail, replayed: boolean): string {
  const lead = replayed ? '幂等重放（服务端未重复执行）：' : '';
  return kind === 'decision'
    ? `${lead}审批已提交：服务端返回状态 ${release.status}、状态版本 ${release.revision}。`
    : `${lead}灰度已提交：服务端返回权重 ${release.weight_percent}%、状态版本 ${release.revision}。`;
}

export function ReleaseWorkbench({ focusReleaseId }: { focusReleaseId?: string }) {
  const [draft, setDraft] = useState('');
  const [connected, setConnected] = useState(false);
  const [list, setList] = useState<Panel<ReleaseSummary[]>>(idlePanel);
  const [detail, setDetail] = useState<Panel<ReleaseDetail>>(idlePanel);
  const [releaseIdDraft, setReleaseIdDraft] = useState('');
  const [decisionReason, setDecisionReason] = useState('');
  const [weightDraft, setWeightDraft] = useState('');
  const [rolloutReason, setRolloutReason] = useState('');
  const [inputMessage, setInputMessage] = useState('');
  const [pendingRollout, setPendingRollout] = useState<RolloutInput | null>(null);
  const [action, setAction] = useState<ActionState>(IDLE_ACTION);

  const sessionRef = useRef<ReleaseSession | null>(null);
  const slots = useRef<Record<SlotName, Slot>>({
    list: { seq: 0, controller: null },
    detail: { seq: 0, controller: null },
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

  /** 身份切换或清除：撤销在途请求，并清空上一身份已加载的全部内容、草稿与待确认操作。 */
  function resetIdentityState() {
    for (const slot of Object.values(slots.current)) {
      slot.controller?.abort();
      slot.controller = null;
      slot.seq += 1;
    }
    sessionRef.current = null;
    setList(idlePanel);
    setDetail(idlePanel);
    setReleaseIdDraft('');
    setDecisionReason('');
    setWeightDraft('');
    setRolloutReason('');
    setInputMessage('');
    setPendingRollout(null);
    setAction(IDLE_ACTION);
  }

  async function loadList(session: ReleaseSession) {
    const { signal, current } = begin('list');
    setList({ status: 'loading', data: null, message: '' });
    try {
      const releases = await session.listReleases(signal);
      if (!current()) return;
      setList({ status: 'ready', data: releases, message: '' });
    } catch (cause) {
      if (!current()) return;
      setList({ status: 'failed', data: null, message: describeError(cause) });
    }
  }

  async function loadDetail(session: ReleaseSession, releaseId: string) {
    const { signal, current } = begin('detail');
    setDetail({ status: 'loading', data: null, message: '' });
    try {
      const release = await session.readRelease(releaseId, signal);
      if (!current()) return;
      setDetail({ status: 'ready', data: release, message: '' });
    } catch (cause) {
      if (!current()) return;
      setDetail({ status: 'failed', data: null, message: describeError(cause) });
    }
  }

  function openRelease(releaseId: string) {
    const session = sessionRef.current;
    const id = releaseId.trim();
    if (!session || !id) return;
    setPendingRollout(null);
    setAction(IDLE_ACTION);
    setInputMessage('');
    void loadDetail(session, id);
  }

  function connect(credential: string) {
    resetIdentityState();
    const session = openReleaseSession(credential);
    sessionRef.current = session;
    setConnected(true);
    void loadList(session);
  }

  function clearIdentity() {
    resetIdentityState();
    setConnected(false);
    setDraft('');
  }

  useEffect(() => {
    if (!focusReleaseId) return;
    setReleaseIdDraft(focusReleaseId);
    const session = sessionRef.current;
    if (connected && session) openRelease(focusReleaseId);
    // 从优化候选跳转到版本中心时按发布包 ID 定位；是否可读仍由服务端判定。
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [focusReleaseId, connected]);

  async function send(pending: PendingAction) {
    const session = sessionRef.current;
    if (!session) return;
    const { signal, current } = begin('action');
    setAction({ status: 'submitting', message: '', attempt: pending, replayable: false });
    try {
      const outcome =
        pending.kind === 'decision'
          ? await session.submitDecision(pending.input, signal)
          : await session.submitRollout(pending.input, signal);
      if (!current()) return;
      const updated = outcome.release;
      setDetail({ status: 'ready', data: updated, message: '' });
      setPendingRollout(null);
      setAction({
        status: 'succeeded',
        message: outcomeMessage(pending.kind, updated, outcome.replayed),
        attempt: null,
        replayable: false,
      });
      setDecisionReason('');
      setRolloutReason('');
      setWeightDraft('');
      // POST 返回 {release, replayed}：界面先按 release 更新详情与状态版本，再以服务端最新读取收敛列表与详情段。
      void loadList(session);
      void loadDetail(session, updated.id);
    } catch (cause) {
      if (!current()) return;
      const kind = failureKind(cause);
      if (kind === 'conflict') {
        // 冲突时只刷新详情并把决定权交回用户，不自动重试，也不复用同一幂等键。
        setPendingRollout(null);
        setAction({
          status: 'conflict',
          message: `${describeError(cause)} 已刷新详情，请确认最新状态与状态版本后重新提交。`,
          attempt: null,
          replayable: false,
        });
        void loadDetail(session, pending.input.releaseId);
        void loadList(session);
        return;
      }
      setAction({
        status: 'failed',
        message: describeError(cause),
        attempt: pending,
        replayable: kind === 'unavailable',
      });
    }
  }

  function submitDecision(decision: 'approve' | 'reject') {
    const session = sessionRef.current;
    const release = detail.data;
    if (!session || !release) return;
    const reason = decisionReason.trim();
    if (!reason) {
      setInputMessage('请填写审批理由后再提交。');
      return;
    }
    setInputMessage('');
    void send({
      kind: 'decision',
      input: {
        releaseId: release.id,
        decision,
        reason,
        expectedRevision: release.revision,
        idempotencyKey: crypto.randomUUID(),
      },
    });
  }

  function prepareRollout() {
    const release = detail.data;
    if (!release) return;
    const weight = parseWeight(weightDraft);
    if (weight === null) {
      setInputMessage('流量权重必须是 0 到 100 之间的整数百分比。');
      return;
    }
    const reason = rolloutReason.trim();
    if (!reason) {
      setInputMessage('请填写灰度理由后再提交。');
      return;
    }
    setInputMessage('');
    // 一次操作生成一个幂等键：确认提交与网络重试复用同一键，取消或重新填写则换新键。
    setPendingRollout({
      releaseId: release.id,
      weightPercent: weight,
      reason,
      expectedRevision: release.revision,
      idempotencyKey: crypto.randomUUID(),
    });
  }

  function confirmRollout() {
    const pending = pendingRollout;
    if (!pending) return;
    void send({ kind: 'rollout', input: pending });
  }

  function replay() {
    const attempt = action.attempt;
    if (!attempt) return;
    void send(attempt);
  }

  const activeId = detail.data?.id ?? '';
  const allowed = detail.data?.allowed_actions ?? [];
  const submitting = action.status === 'submitting';
  const unsupported = allowed.filter((item) => !isReleaseAction(item));

  return (
    <section aria-labelledby="release-heading">
      <h2 id="release-heading">版本中心</h2>
      <p>
        凭据只用于本页面向同源版本中心发起授权请求，不写入源码、URL 或持久化存储；可见发布包、状态版本与可执行动作都由服务端按身份判定。
        页面不推断门控结果：审批、拒绝与灰度按钮只在服务端授权动作里出现，提交沿用当前详情的状态版本与一次操作一个幂等键。
      </p>

      <form
        onSubmit={(event) => {
          event.preventDefault();
          connect(draft);
        }}
      >
        <div className="field">
          <label htmlFor="release-credential">Demo 凭据</label>
          <input
            id="release-credential"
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

      <h3>发布包</h3>
      {list.status === 'idle' && <p>连接身份后显示当前身份可见的发布包。</p>}
      {list.status === 'loading' && <p role="status">正在读取发布包列表…</p>}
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
        <p>当前身份没有可见的发布包。</p>
      )}
      {list.status === 'ready' && list.data && list.data.length > 0 && (
        <ul className="runs">
          {list.data.map((release) => (
            <li key={release.id}>
              <button
                type="button"
                className="secondary"
                aria-current={release.id === activeId ? 'true' : undefined}
                onClick={() => openRelease(release.id)}
              >
                {release.id} · {release.status} · 权重 {release.weight_percent}% · 状态版本 {release.revision} ·
                授权动作 {release.allowed_actions.length > 0 ? release.allowed_actions.join('、') : '无'}
              </button>
            </li>
          ))}
        </ul>
      )}

      <form
        onSubmit={(event) => {
          event.preventDefault();
          openRelease(releaseIdDraft);
        }}
      >
        <div className="field">
          <label htmlFor="release-id">按发布包 ID 打开详情</label>
          <input
            id="release-id"
            value={releaseIdDraft}
            onChange={(event) => setReleaseIdDraft(event.target.value)}
            placeholder="release id"
          />
        </div>
        <button type="submit" disabled={!connected || !releaseIdDraft.trim()}>
          打开详情
        </button>
      </form>

      <h3>发布包详情</h3>
      {detail.status === 'idle' && <p>从列表或发布包 ID 打开一个发布包查看锚点、兼容性、审批与审计。</p>}
      {detail.status === 'loading' && <p role="status">正在读取发布包详情…</p>}
      {detail.status === 'failed' && <p role="alert">{detail.message}</p>}
      {detail.status === 'ready' && detail.data && (
        <>
          <ReleaseDetailView release={detail.data} />

          <h4>审批</h4>
          <p className="status">
            服务端授权动作：{allowed.length > 0 ? allowed.join('、') : '无（当前身份不可操作该发布包）'}。
          </p>
          {unsupported.length > 0 && (
            <p className="status">服务端授权但工作台未提供入口的动作：{unsupported.join('、')}。</p>
          )}
          <div className="field">
            <label htmlFor="release-decision-reason">审批理由</label>
            <textarea
              id="release-decision-reason"
              value={decisionReason}
              onChange={(event) => setDecisionReason(event.target.value)}
              rows={3}
            />
          </div>
          <div className="actions">
            <button
              type="button"
              onClick={() => submitDecision('approve')}
              disabled={!allowed.includes('approve') || submitting}
            >
              通过
            </button>
            <button
              type="button"
              className="secondary"
              onClick={() => submitDecision('reject')}
              disabled={!allowed.includes('reject') || submitting}
            >
              拒绝
            </button>
          </div>

          <h4>灰度</h4>
          <form
            onSubmit={(event) => {
              event.preventDefault();
              prepareRollout();
            }}
          >
            <div className="field">
              <label htmlFor="release-weight">流量权重（整数百分比）</label>
              <input
                id="release-weight"
                inputMode="numeric"
                value={weightDraft}
                onChange={(event) => setWeightDraft(event.target.value)}
                placeholder="0–100"
              />
            </div>
            <div className="field">
              <label htmlFor="release-rollout-reason">灰度理由</label>
              <textarea
                id="release-rollout-reason"
                value={rolloutReason}
                onChange={(event) => setRolloutReason(event.target.value)}
                rows={3}
              />
            </div>
            <button type="submit" disabled={!allowed.includes('rollout') || submitting}>
              提交灰度
            </button>
          </form>

          {inputMessage && <p role="alert">{inputMessage}</p>}

          {pendingRollout && (
            <div className="confirm" role="group" aria-label="确认灰度操作">
              <p>
                确认灰度：发布包 {pendingRollout.releaseId}（状态版本 {pendingRollout.expectedRevision}）权重{' '}
                {detail.data.weight_percent}% → {pendingRollout.weightPercent}%，理由：{pendingRollout.reason}
              </p>
              <div className="actions">
                <button type="button" onClick={confirmRollout} disabled={submitting}>
                  确认提交灰度
                </button>
                <button
                  type="button"
                  className="secondary"
                  onClick={() => setPendingRollout(null)}
                  disabled={submitting}
                >
                  取消
                </button>
              </div>
            </div>
          )}

          <div className="actions">
            <button
              type="button"
              className="secondary"
              onClick={() => {
                const session = sessionRef.current;
                if (session && detail.data) void loadDetail(session, detail.data.id);
              }}
              disabled={submitting}
            >
              刷新详情
            </button>
          </div>
        </>
      )}

      {action.status === 'submitting' && <p role="status">正在提交…</p>}
      {action.status === 'succeeded' && <p role="status">{action.message}</p>}
      {action.status === 'conflict' && <p role="alert">{action.message}</p>}
      {action.status === 'failed' && (
        <p role="alert">
          {action.message}{' '}
          {action.replayable && (
            <button type="button" className="secondary" onClick={replay} disabled={submitting}>
              以同一幂等键重试
            </button>
          )}
        </p>
      )}
    </section>
  );
}
