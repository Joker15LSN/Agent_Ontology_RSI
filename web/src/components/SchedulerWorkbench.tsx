import { useEffect, useRef, useState } from 'react';
import { describeError } from '../http';
import {
  EVENT_TYPES,
  EVENT_TYPE_TEXT,
  isActiveJobPhase,
  JOB_PHASE_TEXT,
  jobTone,
  openSchedulerSession,
  SchedulerError,
  TRIGGER_KINDS,
  TRIGGER_KIND_TEXT,
  type ApproveInput,
  type EventType,
  type JobDetail,
  type JobOutcome,
  type JobSummary,
  type RollbackInput,
  type RollbackOutcome,
  type SchedulerOverview,
  type SchedulerSession,
  type TriggerInput,
  type TriggerKind,
  type VersionEntry,
  type VersionHistory,
} from '../scheduler';
import { EntryList } from './FieldRows';
import { SchedulerJobDetail, type ApproveRequest } from './SchedulerJobDetail';

type PanelStatus = 'idle' | 'loading' | 'ready' | 'failed';
type Panel<T> = { status: PanelStatus; data: T | null; message: string };

type SlotName = 'overview' | 'jobs' | 'job' | 'versions' | 'action';
type Slot = { seq: number; controller: AbortController | null };

type PendingAction =
  | { kind: 'trigger'; input: TriggerInput }
  | { kind: 'approve'; input: ApproveInput }
  | { kind: 'rollback'; input: RollbackInput };

type ActionState = {
  status: 'idle' | 'submitting' | 'succeeded' | 'conflict' | 'failed';
  message: string;
  attempt: PendingAction | null;
  replayable: boolean;
};

const POLL_INTERVAL_MS = 2000;
const IDLE_ACTION: ActionState = { status: 'idle', message: '', attempt: null, replayable: false };

function idlePanel<T>(): Panel<T> {
  return { status: 'idle', data: null, message: '' };
}

function failureKind(cause: unknown): string {
  return cause instanceof SchedulerError ? cause.kind : 'unavailable';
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

function percent(part: number, whole: number): string | null {
  if (!(whole > 0)) return null;
  return `${((part / whole) * 100).toFixed(1)}%`;
}

function flagText(value: boolean | null, yes: string, no: string): string {
  if (value === null) return '服务端未提供';
  return value ? yes : no;
}

function triggerMessage(outcome: JobOutcome): string {
  const lead = outcome.replayed ? '幂等重放（服务端未重复执行）：' : '';
  return `${lead}已受理触发：任务 ${outcome.job.id}，服务端状态 ${outcome.job.status}。`;
}

function approveMessage(outcome: JobOutcome): string {
  const lead = outcome.replayed ? '幂等重放（服务端未重复执行）：' : '';
  return `${lead}签批已提交：任务 ${outcome.job.id}，服务端状态 ${outcome.job.status}、修订号 ${outcome.job.revision}。`;
}

function rollbackMessage(outcome: RollbackOutcome): string {
  const lead = outcome.replayed ? '幂等重放（服务端未重复执行）：' : '';
  return `${lead}回滚已完成：当前发布包 ${outcome.release.release_id}（状态 ${outcome.release.status}），上一发布包 ${
    outcome.previous_release_id ?? '服务端未提供'
  }，服务端实测耗时 ${outcome.rollback_duration_ms} ms，审计 ${outcome.audit_id}。`;
}

function OverviewPanel({ overview }: { overview: SchedulerOverview }) {
  const { budget, triggers, eval_assets: assets, age_evaluation: age, permissions } = overview;
  const used = percent(budget.tokens_used, budget.monthly_token_limit);
  return (
    <div>
      <dl className="anchors">
        <div>
          <dt>服务端模拟时钟</dt>
          <dd>{overview.clock_now}</dd>
        </div>
        <div>
          <dt>月度 Token 预算</dt>
          <dd>
            {budget.tokens_used} / {budget.monthly_token_limit}
            {used ? `（${used}）` : ''}
          </dd>
        </div>
        <div>
          <dt>服务端 usage_ratio</dt>
          <dd>{budget.usage_ratio}</dd>
        </div>
        <div>
          <dt>预警阈值</dt>
          <dd>{budget.warning_threshold}</dd>
        </div>
        <div>
          <dt>80% 预警</dt>
          <dd className={budget.warning_active === true ? 'tone-fail' : undefined}>
            {flagText(budget.warning_active, '已触发预警', '未触发')}
          </dd>
        </div>
        <div>
          <dt>100% 常规批次暂停</dt>
          <dd className={budget.paused_regular === true ? 'tone-fail' : undefined}>
            {flagText(budget.paused_regular, '常规批次已强制暂停', '未暂停')}
          </dd>
        </div>
        <div>
          <dt>单次进化轮次上限</dt>
          <dd>{budget.max_rounds}</dd>
        </div>
        <div>
          <dt>评测题总量</dt>
          <dd>{assets.total_questions}</dd>
        </div>
        <div>
          <dt>可触发</dt>
          <dd>{flagText(permissions.can_trigger, '有权限', '无权限')}</dd>
        </div>
        <div>
          <dt>可回滚</dt>
          <dd>{flagText(permissions.can_rollback, '有权限', '无权限')}</dd>
        </div>
        <div>
          <dt>可签批业务域</dt>
          <dd className={permissions.approvable_domains.length > 0 ? undefined : 'missing'}>
            {permissions.approvable_domains.length > 0 ? permissions.approvable_domains.join('、') : '服务端未授权任何业务域'}
          </dd>
        </div>
      </dl>

      {budget.monthly_token_limit > 0 && (
        <progress
          value={Math.min(Math.max(budget.tokens_used, 0), budget.monthly_token_limit)}
          max={budget.monthly_token_limit}
          aria-label={`月度 Token 预算 ${budget.tokens_used}/${budget.monthly_token_limit}`}
        />
      )}

      <h4>触发口径</h4>
      <ul>
        <li>
          常规批次：累计有效轨迹 {triggers.trajectories_since_checkpoint} / 阈值 {triggers.trajectory_threshold}；
          距上次 Checkpoint {triggers.days_since_checkpoint} 天 / 阈值 {triggers.days_threshold} 天。
        </li>
        <li>
          高优事件：单业务域日准确率下滑 &gt; {triggers.accuracy_drop_threshold_pp} pp。
        </li>
      </ul>

      <h4>四域评测资产</h4>
      <EntryList entries={assets.domains} emptyText="服务端未返回业务域清单。" />

      <h4>Apache AGE 多跳评估</h4>
      <dl className="anchors">
        <div>
          <dt>是否已评估</dt>
          <dd className={age.evaluated === null ? 'missing' : undefined}>
            {flagText(age.evaluated, '已评估', '未评估')}
          </dd>
        </div>
        <div>
          <dt>负载阈值（跳）</dt>
          <dd>{age.threshold_hops}</dd>
        </div>
        <div>
          <dt>实测最大跳数</dt>
          <dd className={age.max_observed_hops === null ? 'missing' : undefined}>
            {age.max_observed_hops ?? '服务端未提供'}
          </dd>
        </div>
        <div>
          <dt>服务端建议</dt>
          <dd className={age.recommendation ? undefined : 'missing'}>{age.recommendation ?? '服务端未提供'}</dd>
        </div>
        <div>
          <dt>理由</dt>
          <dd className={age.rationale ? undefined : 'missing'}>{age.rationale ?? '服务端未提供'}</dd>
        </div>
      </dl>
    </div>
  );
}

function JobQueueTable({
  jobs,
  activeId,
  onOpen,
}: {
  jobs: JobSummary[];
  activeId: string;
  onOpen: (jobId: string) => void;
}) {
  return (
    <table>
      <thead>
        <tr>
          <th scope="col">任务 ID</th>
          <th scope="col">类型</th>
          <th scope="col">优先级</th>
          <th scope="col">状态</th>
          <th scope="col">轮次 / 上限</th>
          <th scope="col">消耗 Token</th>
          <th scope="col">触发原因</th>
          <th scope="col">详情</th>
        </tr>
      </thead>
      <tbody>
        {jobs.map((job) => (
          <tr key={job.id}>
            <th scope="row" className="identifier">
              {job.id}
            </th>
            <td>{job.kind}</td>
            <td>{job.priority}</td>
            <td>
              <span className={`status-token tone-${jobTone(job.status)}`}>{JOB_PHASE_TEXT[job.phase]}</span>（
              {job.status}）
            </td>
            <td>
              {job.round_count} / {job.max_rounds}
            </td>
            <td>{job.tokens_spent}</td>
            <td>{job.trigger_reason}</td>
            <td>
              <button
                type="button"
                className="secondary"
                aria-current={job.id === activeId ? 'true' : undefined}
                onClick={() => onOpen(job.id)}
              >
                打开
              </button>
            </td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

function VersionTable({
  versions,
  onPrepareRollback,
  submitting,
}: {
  versions: VersionHistory;
  onPrepareRollback: (entry: VersionEntry) => void;
  submitting: boolean;
}) {
  return (
    <table>
      <thead>
        <tr>
          <th scope="col">发布包 ID</th>
          <th scope="col">本体 / Harness / 模型</th>
          <th scope="col">状态</th>
          <th scope="col">权重</th>
          <th scope="col">修订号</th>
          <th scope="col">业务域</th>
          <th scope="col">服务端授权回滚</th>
          <th scope="col">更新时间</th>
          <th scope="col">操作</th>
        </tr>
      </thead>
      <tbody>
        {versions.history.map((entry) => (
          <tr key={entry.release_id}>
            <th scope="row" className="identifier">
              {entry.release_id}
              {entry.release_id === versions.active_release_id && <span className="badge">当前生效</span>}
            </th>
            <td>
              {entry.ontology_version ?? '服务端未提供'} / {entry.harness_version ?? '服务端未提供'} /{' '}
              {entry.model_version ?? '服务端未提供'}
            </td>
            <td>{entry.status}</td>
            <td>{entry.weight_percent}%</td>
            <td>{entry.revision}</td>
            <td>
              {entry.domains.length > 0
                ? entry.domains.map((domain) => domain.label).join('、')
                : '服务端未提供'}
            </td>
            <td className={entry.can_rollback === null ? 'missing' : undefined}>
              {flagText(entry.can_rollback, '可回滚', '不可回滚')}
            </td>
            <td className={entry.updated_at ? undefined : 'missing'}>{entry.updated_at ?? '服务端未提供'}</td>
            <td>
              {entry.can_rollback === true ? (
                <button
                  type="button"
                  className="secondary"
                  onClick={() => onPrepareRollback(entry)}
                  disabled={submitting}
                >
                  回滚
                </button>
              ) : (
                <span className="status">服务端未授权</span>
              )}
            </td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

export function SchedulerWorkbench() {
  const [draft, setDraft] = useState('');
  const [connected, setConnected] = useState(false);
  const [overview, setOverview] = useState<Panel<SchedulerOverview>>(idlePanel);
  const [jobs, setJobs] = useState<Panel<JobSummary[]>>(idlePanel);
  const [job, setJob] = useState<Panel<JobDetail>>(idlePanel);
  const [versions, setVersions] = useState<Panel<VersionHistory>>(idlePanel);
  const [action, setAction] = useState<ActionState>(IDLE_ACTION);
  const [jobIdDraft, setJobIdDraft] = useState('');
  const [eventType, setEventType] = useState<EventType>('ddl_change');
  const [domainDraft, setDomainDraft] = useState('');
  const [dropDraft, setDropDraft] = useState('');
  const [inputMessage, setInputMessage] = useState('');
  const [rollbackReason, setRollbackReason] = useState('');
  const [rollbackTarget, setRollbackTarget] = useState('');
  const [pendingRollback, setPendingRollback] = useState<RollbackInput | null>(null);
  const [rollbackOutcome, setRollbackOutcome] = useState<RollbackOutcome | null>(null);
  const [pollNote, setPollNote] = useState('');

  const sessionRef = useRef<SchedulerSession | null>(null);
  const submittingRef = useRef(false);
  const slots = useRef<Record<SlotName, Slot>>({
    overview: { seq: 0, controller: null },
    jobs: { seq: 0, controller: null },
    job: { seq: 0, controller: null },
    versions: { seq: 0, controller: null },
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

  // 每次请求占用一个序号：中止在途请求并让迟到响应失效，避免旧身份或旧任务覆盖当前视图。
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

  /** 身份切换或清除：撤销在途请求与轮询，并清空上一身份已加载的全部内容、草稿、确认区与回滚回执。 */
  function resetIdentityState() {
    for (const slot of Object.values(slots.current)) {
      slot.controller?.abort();
      slot.controller = null;
      slot.seq += 1;
    }
    sessionRef.current = null;
    submittingRef.current = false;
    setOverview(idlePanel);
    setJobs(idlePanel);
    setJob(idlePanel);
    setVersions(idlePanel);
    setAction(IDLE_ACTION);
    setJobIdDraft('');
    setEventType('ddl_change');
    setDomainDraft('');
    setDropDraft('');
    setInputMessage('');
    setRollbackReason('');
    setRollbackTarget('');
    setPendingRollback(null);
    setRollbackOutcome(null);
    setPollNote('');
  }

  async function loadOverview(session: SchedulerSession) {
    const { signal, current } = begin('overview');
    setOverview({ status: 'loading', data: null, message: '' });
    try {
      const data = await session.readOverview(signal);
      if (!current()) return;
      setOverview({ status: 'ready', data, message: '' });
    } catch (cause) {
      if (!current()) return;
      setOverview({ status: 'failed', data: null, message: describeError(cause) });
    }
  }

  async function loadJobs(session: SchedulerSession) {
    const { signal, current } = begin('jobs');
    setJobs({ status: 'loading', data: null, message: '' });
    try {
      const list = await session.listJobs(signal);
      if (!current()) return;
      setJobs({ status: 'ready', data: list, message: '' });
    } catch (cause) {
      if (!current()) return;
      setJobs({ status: 'failed', data: null, message: describeError(cause) });
    }
  }

  async function loadVersions(session: SchedulerSession) {
    const { signal, current } = begin('versions');
    setVersions({ status: 'loading', data: null, message: '' });
    try {
      const data = await session.readVersions(signal);
      if (!current()) return;
      setVersions({ status: 'ready', data, message: '' });
    } catch (cause) {
      if (!current()) return;
      setVersions({ status: 'failed', data: null, message: describeError(cause) });
    }
  }

  /** 双签只开启观察状态。等待 Worker 实际放量，随后按调度周期跟踪晋升。 */
  async function followJob(
    session: SchedulerSession,
    jobId: string,
    initial: JobDetail,
    signal: AbortSignal,
    current: () => boolean,
  ) {
    let latest = initial;
    while (isActiveJobPhase(latest.phase)) {
      const previousWeight = latest.canary?.weight_percent;
      await wait(latest.canary ? 5000 : POLL_INTERVAL_MS, signal);
      if (!current()) return;
      try {
        latest = await session.readJob(jobId, signal);
      } catch (cause) {
        if (!current()) return;
        setPollNote(`自动刷新中断：${describeError(cause)}。可手动刷新任务。`);
        return;
      }
      if (!current()) return;
      setJob({ status: 'ready', data: latest, message: '' });
      if (latest.phase === 'canary_observing' && latest.canary?.weight_percent !== previousWeight) {
        void loadVersions(session);
        void loadOverview(session);
        void loadJobs(session);
      }
    }
    if (!current()) return;
    setPollNote(
      latest.phase === 'unknown' ? `服务端状态取值 ${latest.status} 未识别，已停止自动刷新。` : '',
    );
    void loadJobs(session);
    void loadOverview(session);
    void loadVersions(session);
  }

  async function openJob(session: SchedulerSession, jobId: string) {
    const id = jobId.trim();
    if (!id) return;
    const { signal, current } = begin('job');
    setJob({ status: 'loading', data: null, message: '' });
    setPollNote('');
    try {
      const first = await session.readJob(id, signal);
      if (!current()) return;
      setJob({ status: 'ready', data: first, message: '' });
      if (first.phase === 'canary_observing') void loadVersions(session);
      await followJob(session, id, first, signal, current);
    } catch (cause) {
      if (!current()) return;
      setJob({ status: 'failed', data: null, message: describeError(cause) });
    }
  }

  function openJobFromView(jobId: string) {
    const session = sessionRef.current;
    if (session) void openJob(session, jobId);
  }

  async function send(pending: PendingAction) {
    const session = sessionRef.current;
    if (!session || submittingRef.current) return;
    submittingRef.current = true;
    const { signal, current } = begin('action');
    setAction({ status: 'submitting', message: '', attempt: pending, replayable: false });
    try {
      if (pending.kind === 'trigger') {
        const outcome = await session.trigger(pending.input, signal);
        if (!current()) return;
        setAction({ status: 'succeeded', message: triggerMessage(outcome), attempt: null, replayable: false });
        void loadJobs(session);
        void openJob(session, outcome.job.id);
      } else if (pending.kind === 'approve') {
        const outcome = await session.approve(pending.input, signal);
        if (!current()) return;
        setAction({ status: 'succeeded', message: approveMessage(outcome), attempt: null, replayable: false });
        void loadJobs(session);
        void openJob(session, outcome.job.id);
      } else {
        const outcome = await session.rollback(pending.input, signal);
        if (!current()) return;
        setRollbackOutcome(outcome);
        setPendingRollback(null);
        setRollbackReason('');
        setRollbackTarget('');
        setAction({ status: 'succeeded', message: rollbackMessage(outcome), attempt: null, replayable: false });
        void loadVersions(session);
      }
    } catch (cause) {
      if (!current()) return;
      const kind = failureKind(cause);
      if (kind === 'conflict') {
        // 冲突时只刷新服务端状态并把决定权交回用户：不自动重试，也不复用同一幂等键。
        if (pending.kind === 'rollback') {
          setPendingRollback(null);
          setAction({
            status: 'conflict',
            message: `${describeError(cause)} 已刷新版本历史并清理确认区，请确认最新修订号后重新发起回滚。`,
            attempt: null,
            replayable: false,
          });
          void loadVersions(session);
          return;
        }
        setAction({
          status: 'conflict',
          message: `${describeError(cause)} 已刷新任务状态，请确认最新修订号后重新提交。`,
          attempt: null,
          replayable: false,
        });
        void loadJobs(session);
        if (pending.kind === 'approve') void openJob(session, pending.input.jobId);
        return;
      }
      setAction({
        status: 'failed',
        message: describeError(cause),
        attempt: pending,
        replayable: kind === 'unavailable',
      });
    } finally {
      submittingRef.current = false;
    }
  }

  function trigger(kind: TriggerKind) {
    const session = sessionRef.current;
    if (!session) return;
    const input: TriggerInput = { kind, idempotencyKey: crypto.randomUUID() };
    if (kind === 'high_priority_event') {
      input.eventType = eventType;
      const domain = domainDraft.trim();
      if (domain) input.domain = domain;
      if (eventType === 'accuracy_drop') {
        const raw = dropDraft.trim();
        const value = Number(raw);
        if (!raw || !Number.isFinite(value)) {
          setInputMessage('准确率下滑幅度必须填写数字（百分点）。');
          return;
        }
        input.accuracyDropPp = value;
      }
    }
    setInputMessage('');
    void send({ kind: 'trigger', input });
  }

  function approve(request: ApproveRequest) {
    const session = sessionRef.current;
    const current = job.data;
    if (!session || !current) return;
    void send({
      kind: 'approve',
      input: {
        jobId: current.id,
        domain: request.domain,
        decision: request.decision,
        reason: request.reason,
        expectedRevision: current.revision,
        idempotencyKey: crypto.randomUUID(),
      },
    });
  }

  function prepareRollback(entry: VersionEntry) {
    const reason = rollbackReason.trim();
    if (!reason) {
      setInputMessage('请填写回滚理由后再发起回滚。');
      return;
    }
    setInputMessage('');
    // 一次操作生成一个幂等键：确认提交与网络重试复用同一键，取消或重新填写则换新键。
    const input: RollbackInput = {
      releaseId: entry.release_id,
      reason,
      expectedRevision: entry.revision,
      idempotencyKey: crypto.randomUUID(),
    };
    const target = rollbackTarget.trim();
    if (target) input.targetReleaseId = target;
    setPendingRollback(input);
  }

  function confirmRollback() {
    const pending = pendingRollback;
    if (pending) void send({ kind: 'rollback', input: pending });
  }

  function replay() {
    const attempt = action.attempt;
    if (attempt) void send(attempt);
  }

  function connect(credential: string) {
    resetIdentityState();
    const session = openSchedulerSession(credential);
    sessionRef.current = session;
    setConnected(true);
    void loadOverview(session);
    void loadJobs(session);
    void loadVersions(session);
  }

  function clearIdentity() {
    resetIdentityState();
    setConnected(false);
    setDraft('');
  }

  const permissions = overview.data?.permissions ?? null;
  const canTrigger = permissions?.can_trigger === true;
  const canRollback = permissions?.can_rollback === true;
  const approvableDomains = permissions?.approvable_domains ?? [];
  const domainOptions = (overview.data?.eval_assets.domains ?? []).map((entry) => entry.label);
  const submitting = action.status === 'submitting';
  const activeJobId = job.data?.id ?? '';

  return (
    <section aria-labelledby="scheduler-heading">
      <h2 id="scheduler-heading">调度与四域演示</h2>
      <p>
        凭据只用于本页面向同源调度接口发起授权请求，不写入源码、URL 或持久化存储；可见任务、能否触发、能否回滚与可签批业务域都由服务端按身份判定。
        模拟时钟只读服务端给出的时刻，页面不自带时刻；预算、轮次上限、触发口径、评测资产与多跳评估结论一律按服务端原样展示。
        触发、签批与回滚都带一次操作一个幂等键与当前修订号；冲突时只刷新服务端状态并交回决定，页面不从空值或示意数据推断放行。
      </p>

      <form
        onSubmit={(event) => {
          event.preventDefault();
          connect(draft);
        }}
      >
        <div className="field">
          <label htmlFor="scheduler-credential">Demo 凭据</label>
          <input
            id="scheduler-credential"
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

      <h3>预算与触发概览</h3>
      {overview.status === 'idle' && <p>连接身份后显示服务端模拟时钟、预算、触发口径与评测资产。</p>}
      {overview.status === 'loading' && <p role="status">正在读取调度概览…</p>}
      {overview.status === 'failed' && (
        <p role="alert">
          {overview.message}{' '}
          <button
            type="button"
            className="secondary"
            onClick={() => {
              const session = sessionRef.current;
              if (session) void loadOverview(session);
            }}
          >
            重试
          </button>
        </p>
      )}
      {overview.status === 'ready' && overview.data && <OverviewPanel overview={overview.data} />}

      <h3>授权触发</h3>
      {!connected && <p>连接身份后按服务端授权显示触发入口。</p>}
      {connected && overview.status === 'ready' && !canTrigger && (
        <p className="status">服务端判定当前身份没有触发权限，页面不提供触发入口。</p>
      )}
      {connected && canTrigger && (
        <>
          <div className="actions">
            {TRIGGER_KINDS.map((kind) => (
              <button key={kind} type="button" onClick={() => trigger(kind)} disabled={submitting}>
                触发{TRIGGER_KIND_TEXT[kind]}
              </button>
            ))}
          </div>
          <div className="field">
            <label htmlFor="scheduler-event-type">高优事件类型</label>
            <select
              id="scheduler-event-type"
              value={eventType}
              onChange={(event) => setEventType(event.target.value as EventType)}
            >
              {EVENT_TYPES.map((type) => (
                <option key={type} value={type}>
                  {EVENT_TYPE_TEXT[type]}
                </option>
              ))}
            </select>
          </div>
          <div className="field">
            <label htmlFor="scheduler-domain">高优事件业务域（可选）</label>
            <input
              id="scheduler-domain"
              value={domainDraft}
              list="scheduler-domain-options"
              onChange={(event) => setDomainDraft(event.target.value)}
              placeholder="留空则由服务端判定"
            />
            <datalist id="scheduler-domain-options">
              {domainOptions.map((domain) => (
                <option key={domain} value={domain} />
              ))}
            </datalist>
          </div>
          <div className="field">
            <label htmlFor="scheduler-drop">准确率下滑幅度（pp，仅准确率骤降事件使用）</label>
            <input
              id="scheduler-drop"
              inputMode="decimal"
              value={dropDraft}
              onChange={(event) => setDropDraft(event.target.value)}
              disabled={eventType !== 'accuracy_drop'}
              placeholder="例如 6.5"
            />
          </div>
        </>
      )}
      {inputMessage && <p role="alert">{inputMessage}</p>}

      {action.status === 'submitting' && <p role="status">正在提交到受控入口…</p>}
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

      <h3>任务队列</h3>
      {jobs.status === 'idle' && <p>连接身份后显示当前身份可见的任务队列。</p>}
      {jobs.status === 'loading' && <p role="status">正在读取任务队列…</p>}
      {jobs.status === 'failed' && (
        <p role="alert">
          {jobs.message}{' '}
          <button
            type="button"
            className="secondary"
            onClick={() => {
              const session = sessionRef.current;
              if (session) void loadJobs(session);
            }}
          >
            重试
          </button>
        </p>
      )}
      {jobs.status === 'ready' && jobs.data && jobs.data.length === 0 && <p>当前身份还没有可见的任务。</p>}
      {jobs.status === 'ready' && jobs.data && jobs.data.length > 0 && (
        <JobQueueTable jobs={jobs.data} activeId={activeJobId} onOpen={openJobFromView} />
      )}

      <form
        onSubmit={(event) => {
          event.preventDefault();
          openJobFromView(jobIdDraft);
        }}
      >
        <div className="field">
          <label htmlFor="scheduler-job-id">按任务 ID 打开详情</label>
          <input
            id="scheduler-job-id"
            value={jobIdDraft}
            onChange={(event) => setJobIdDraft(event.target.value)}
            placeholder="job id"
          />
        </div>
        <button type="submit" disabled={!connected || !jobIdDraft.trim()}>
          打开任务
        </button>
      </form>

      <h3>任务详情</h3>
      {job.status === 'idle' && <p>从任务队列或任务 ID 打开一个任务查看七角色步骤、对齐、审批与灰度。</p>}
      {job.status === 'loading' && <p role="status">正在读取任务详情…</p>}
      {job.status === 'failed' && <p role="alert">{job.message}</p>}
      {job.status === 'ready' && job.data && (
        <>
          <SchedulerJobDetail
            job={job.data}
            approvableDomains={approvableDomains}
            onApprove={approve}
            submitting={submitting}
          />
          <div className="actions">
            <button type="button" className="secondary" onClick={() => openJobFromView(job.data!.id)}>
              刷新任务
            </button>
          </div>
        </>
      )}
      {pollNote && <p className="status">{pollNote}</p>}

      <h3>版本历史与授权回滚</h3>
      {versions.status === 'idle' && <p>连接身份后显示与版本中心同源的版本历史。</p>}
      {versions.status === 'loading' && <p role="status">正在读取版本历史…</p>}
      {versions.status === 'failed' && (
        <p role="alert">
          {versions.message}{' '}
          <button
            type="button"
            className="secondary"
            onClick={() => {
              const session = sessionRef.current;
              if (session) void loadVersions(session);
            }}
          >
            重试
          </button>
        </p>
      )}
      {versions.status === 'ready' && versions.data && versions.data.history.length === 0 && (
        <p>当前身份没有可见的版本历史。</p>
      )}
      {versions.status === 'ready' && versions.data && versions.data.history.length > 0 && (
        <>
          <p className="status">
            当前生效发布包：{versions.data.active_release_id ?? '服务端未提供'}；服务端全局回滚权限：
            {flagText(canRollback, '有权限', '无权限')}。逐行是否可回滚以服务端 `can_rollback` 为准。
          </p>
          <VersionTable
            versions={versions.data}
            onPrepareRollback={prepareRollback}
            submitting={submitting}
          />
          <div className="field">
            <label htmlFor="scheduler-rollback-reason">回滚理由</label>
            <textarea
              id="scheduler-rollback-reason"
              rows={3}
              value={rollbackReason}
              onChange={(event) => setRollbackReason(event.target.value)}
            />
          </div>
          <div className="field">
            <label htmlFor="scheduler-rollback-target">回滚目标发布包（可选）</label>
            <select
              id="scheduler-rollback-target"
              value={rollbackTarget}
              onChange={(event) => setRollbackTarget(event.target.value)}
            >
              <option value="">由服务端按稳定发布包判定</option>
              {versions.data.history.map((entry) => (
                <option key={entry.release_id} value={entry.release_id}>
                  {entry.release_id}（状态 {entry.status}，权重 {entry.weight_percent}%）
                </option>
              ))}
            </select>
          </div>
        </>
      )}

      {pendingRollback && (
        <div className="confirm" role="group" aria-label="确认回滚操作">
          <p>
            确认回滚：发布包 {pendingRollback.releaseId}（修订号 {pendingRollback.expectedRevision}）→ 目标{' '}
            {pendingRollback.targetReleaseId ?? '服务端判定的稳定发布包'}，理由：{pendingRollback.reason}。
            幂等键 {pendingRollback.idempotencyKey}。
          </p>
          <div className="actions">
            <button type="button" onClick={confirmRollback} disabled={submitting}>
              确认提交回滚
            </button>
            <button
              type="button"
              className="secondary"
              onClick={() => setPendingRollback(null)}
              disabled={submitting}
            >
              取消
            </button>
          </div>
        </div>
      )}

      {rollbackOutcome && (
        <>
          <h4>回滚结果（服务端实测）</h4>
          <dl className="anchors">
            <div>
              <dt>当前发布包</dt>
              <dd>{rollbackOutcome.release.release_id}</dd>
            </div>
            <div>
              <dt>状态</dt>
              <dd>{rollbackOutcome.release.status}</dd>
            </div>
            <div>
              <dt>上一发布包</dt>
              <dd className={rollbackOutcome.previous_release_id ? undefined : 'missing'}>
                {rollbackOutcome.previous_release_id ?? '服务端未提供'}
              </dd>
            </div>
            <div>
              <dt>实测耗时</dt>
              <dd>{rollbackOutcome.rollback_duration_ms} ms</dd>
            </div>
            <div>
              <dt>审计 ID</dt>
              <dd className="identifier">{rollbackOutcome.audit_id}</dd>
            </div>
            <div>
              <dt>是否幂等重放</dt>
              <dd>{rollbackOutcome.replayed ? '是（服务端未重复执行）' : '否'}</dd>
            </div>
          </dl>
        </>
      )}
    </section>
  );
}
