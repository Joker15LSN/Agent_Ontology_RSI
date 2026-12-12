import { useState } from 'react';
import {
  JOB_PHASE_TEXT,
  jobTone,
  type ApprovalDecision,
  type CanaryView,
  type CrossDomainAlignmentView,
  type JobApproval,
  type JobDetail,
  type JobStep,
  type L4DagView,
} from '../scheduler';
import { EntryList, FieldRows } from './FieldRows';

export type ApproveRequest = { domain: string; decision: ApprovalDecision; reason: string };

function nullableText(value: string | null): string {
  return value ?? '服务端未提供';
}

function StepTable({ steps }: { steps: JobStep[] }) {
  if (steps.length === 0) return <p className="status">服务端尚未返回角色步骤。</p>;
  return (
    <table>
      <thead>
        <tr>
          <th scope="col">角色</th>
          <th scope="col">状态</th>
          <th scope="col">尝试次数</th>
          <th scope="col">幂等键</th>
          <th scope="col">输入摘要</th>
          <th scope="col">输出摘要</th>
          <th scope="col">更新时间</th>
        </tr>
      </thead>
      <tbody>
        {steps.map((step, index) => (
          <tr key={`${step.role}-${index}`}>
            <th scope="row">{step.role}</th>
            <td>{step.status}</td>
            <td>{step.attempt}</td>
            <td className="identifier">{step.idempotency_key}</td>
            <td className={step.input_summary ? undefined : 'missing'}>{nullableText(step.input_summary)}</td>
            <td className={step.output_summary ? undefined : 'missing'}>{nullableText(step.output_summary)}</td>
            <td className={step.updated_at ? undefined : 'missing'}>{nullableText(step.updated_at)}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

function L4DagSection({ dag }: { dag: L4DagView }) {
  return (
    <>
      <p className="status">
        服务端校验：{dag.validated === null ? '服务端未提供校验位' : dag.validated ? '已通过确定性校验' : '未通过校验'}。
        页面不据此推断放行。
      </p>
      <h5>安全算子库</h5>
      {dag.operators.length === 0 ? (
        <p className="status">服务端未返回算子清单。</p>
      ) : (
        <ul className="chips">
          {dag.operators.map((operator, index) => (
            <li key={`${operator.label}-${index}`}>{operator.label}</li>
          ))}
        </ul>
      )}
      <h5>DAG 节点</h5>
      <EntryList entries={dag.nodes} emptyText="服务端未返回 DAG 节点。" />
      {dag.rows.length > 0 && <FieldRows rows={dag.rows} />}
    </>
  );
}

function AlignmentSection({ alignment }: { alignment: CrossDomainAlignmentView }) {
  return (
    <>
      <dl className="anchors">
        <div>
          <dt>时间粒度</dt>
          <dd className={alignment.time_grain ? undefined : 'missing'}>{nullableText(alignment.time_grain)}</dd>
        </div>
        <div>
          <dt>组织范围对齐</dt>
          <dd className={alignment.org_scope_aligned === null ? 'missing' : undefined}>
            {alignment.org_scope_aligned === null
              ? '服务端未提供'
              : alignment.org_scope_aligned
                ? '已对齐'
                : '未对齐'}
          </dd>
        </div>
      </dl>
      <h5>参与业务域</h5>
      <EntryList entries={alignment.domains} emptyText="服务端未返回参与业务域。" />
      <h5>区域</h5>
      <EntryList entries={alignment.regions} emptyText="服务端未返回区域清单。" />
      {alignment.rows.length > 0 && <FieldRows rows={alignment.rows} />}
    </>
  );
}

function CanarySection({ canary }: { canary: CanaryView }) {
  const required = canary.observe_hours_required;
  const elapsed = canary.observe_hours_elapsed;
  const ratio = required > 0 ? Math.min(Math.max(elapsed / required, 0), 1) : null;
  return (
    <>
      <dl className="anchors">
        <div>
          <dt>灰度发布包</dt>
          <dd>{canary.release_id}</dd>
        </div>
        <div>
          <dt>灰度权重</dt>
          <dd>{canary.weight_percent}%</dd>
        </div>
        <div>
          <dt>开始时刻</dt>
          <dd>{canary.started_at}</dd>
        </div>
        <div>
          <dt>观察进度</dt>
          <dd>
            {elapsed} / {required} 小时
          </dd>
        </div>
        <div>
          <dt>可全量切换</dt>
          <dd className={canary.ready_to_promote === null ? 'missing' : undefined}>
            {canary.ready_to_promote === null
              ? '服务端未提供'
              : canary.ready_to_promote
                ? '服务端判定可全量'
                : '服务端判定尚不可全量'}
          </dd>
        </div>
      </dl>
      {ratio !== null && (
        <progress value={ratio} max={1} aria-label={`灰度观察 ${elapsed}/${required} 小时`} />
      )}
    </>
  );
}

function ApprovalSection({
  approvals,
  approvableDomains,
  onApprove,
  submitting,
}: {
  approvals: JobApproval[];
  approvableDomains: string[];
  onApprove: (request: ApproveRequest) => void;
  submitting: boolean;
}) {
  const [reason, setReason] = useState('');
  const [message, setMessage] = useState('');

  function decide(domain: string, decision: ApprovalDecision) {
    const text = reason.trim();
    if (!text) {
      setMessage('请填写签批理由后再提交。');
      return;
    }
    setMessage('');
    onApprove({ domain, decision, reason: text });
  }

  if (approvals.length === 0) return <p className="status">服务端尚未返回审批项。</p>;
  return (
    <>
      <table>
        <thead>
          <tr>
            <th scope="col">业务域</th>
            <th scope="col">要求角色</th>
            <th scope="col">状态</th>
            <th scope="col">签批人</th>
            <th scope="col">理由</th>
            <th scope="col">决定时刻</th>
            <th scope="col">授权签批</th>
          </tr>
        </thead>
        <tbody>
          {approvals.map((approval, index) => {
            const authorized = approvableDomains.includes(approval.domain);
            return (
              <tr key={`${approval.domain}-${index}`}>
                <th scope="row">{approval.domain}</th>
                <td>{approval.required_role}</td>
                <td>{approval.status}</td>
                <td className={approval.actor ? undefined : 'missing'}>{nullableText(approval.actor)}</td>
                <td className={approval.reason ? undefined : 'missing'}>{nullableText(approval.reason)}</td>
                <td className={approval.decided_at ? undefined : 'missing'}>{nullableText(approval.decided_at)}</td>
                <td>
                  {authorized ? (
                    <span className="actions">
                      <button
                        type="button"
                        onClick={() => decide(approval.domain, 'approve')}
                        disabled={submitting}
                      >
                        通过
                      </button>
                      <button
                        type="button"
                        className="secondary"
                        onClick={() => decide(approval.domain, 'reject')}
                        disabled={submitting}
                      >
                        拒绝
                      </button>
                    </span>
                  ) : (
                    <span className="status">当前身份无该域签批权</span>
                  )}
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
      {approvableDomains.length > 0 && (
        <div className="field">
          <label htmlFor="scheduler-approval-reason">签批理由</label>
          <textarea
            id="scheduler-approval-reason"
            rows={3}
            value={reason}
            onChange={(event) => setReason(event.target.value)}
          />
        </div>
      )}
      {message && <p role="alert">{message}</p>}
    </>
  );
}

export function SchedulerJobDetail({
  job,
  approvableDomains,
  onApprove,
  submitting,
}: {
  job: JobDetail;
  approvableDomains: string[];
  onApprove: (request: ApproveRequest) => void;
  submitting: boolean;
}) {
  return (
    <div>
      <dl className="anchors">
        <div>
          <dt>任务 ID</dt>
          <dd>{job.id}</dd>
        </div>
        <div>
          <dt>类型</dt>
          <dd>{job.kind}</dd>
        </div>
        <div>
          <dt>优先级</dt>
          <dd>{job.priority}</dd>
        </div>
        <div>
          <dt>状态</dt>
          <dd>
            <span className={`status-token tone-${jobTone(job.status)}`}>{JOB_PHASE_TEXT[job.phase]}</span>
            （服务端取值 {job.status}）
          </dd>
        </div>
        <div>
          <dt>触发原因</dt>
          <dd>{job.trigger_reason}</dd>
        </div>
        <div>
          <dt>轮次 / 上限</dt>
          <dd>
            {job.round_count} / {job.max_rounds}
          </dd>
        </div>
        <div>
          <dt>消耗 Token</dt>
          <dd>{job.tokens_spent}</dd>
        </div>
        <div>
          <dt>快照版本</dt>
          <dd className={job.snapshot_version ? undefined : 'missing'}>{nullableText(job.snapshot_version)}</dd>
        </div>
        <div>
          <dt>绑定发布包</dt>
          <dd className={job.release_bundle_id ? undefined : 'missing'}>{nullableText(job.release_bundle_id)}</dd>
        </div>
        <div>
          <dt>修订号</dt>
          <dd>{job.revision}</dd>
        </div>
        <div>
          <dt>受理幂等键</dt>
          <dd className="identifier">{job.idempotency_key}</dd>
        </div>
        <div>
          <dt>创建时刻</dt>
          <dd>{job.created_at}</dd>
        </div>
        <div>
          <dt>更新时刻</dt>
          <dd>{job.updated_at}</dd>
        </div>
      </dl>

      <h4>七角色步骤（服务端返回 {job.steps.length} 个）</h4>
      <StepTable steps={job.steps} />

      <h4>受控 L4 DAG</h4>
      {job.l4_dag === null ? (
        <p className="status">服务端尚未生成受控 L4 DAG。</p>
      ) : (
        <L4DagSection dag={job.l4_dag} />
      )}

      <h4>经营＋员工同期与组织范围对齐核验</h4>
      {job.cross_domain_alignment === null ? (
        <p className="status">服务端尚未生成跨域对齐核验。</p>
      ) : (
        <AlignmentSection alignment={job.cross_domain_alignment} />
      )}

      <h4>双 Owner 审批</h4>
      <ApprovalSection
        approvals={job.approvals}
        approvableDomains={approvableDomains}
        onApprove={onApprove}
        submitting={submitting}
      />

      <h4>灰度与模拟观察</h4>
      {job.canary === null ? (
        <p className="status">服务端尚未进入灰度观察。</p>
      ) : (
        <CanarySection canary={job.canary} />
      )}

      <h4>服务端说明与失败</h4>
      {job.notes.length === 0 && job.failures.length === 0 ? (
        <p className="status">服务端未给出说明或失败记录。</p>
      ) : (
        <ul>
          {job.notes.map((note, index) => (
            <li key={`note-${index}`}>{note}</li>
          ))}
          {job.failures.map((failure, index) => (
            <li key={`failure-${index}`} className="tone-fail">
              {failure}
            </li>
          ))}
        </ul>
      )}
    </div>
  );
}
