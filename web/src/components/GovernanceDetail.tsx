import type {
  Candidate,
  EvaluationLayer,
  FieldRow,
  IssueDetail,
  IssueSummary,
  PatchOperation,
  Prediction,
  Transition,
} from '../governance';

export const STATE_TEXT: Record<IssueSummary['state'], string> = {
  DETECTED: '已检测',
  EVIDENCE_COLLECTED: '已收集证据',
  GAP_ANALYZED: '已完成差距分析',
  PATCH_PROPOSED: '已提出 Patch',
  VALIDATED: '已通过确定性校验',
  IMPACT_ANALYZED: '已完成影响面分析',
  GATED: '已过门控',
  PENDING_APPROVAL: '待审批',
  PUBLISHED: '已发布',
  REJECTED: '已驳回',
  INCOMPLETE: '已终止（预算耗尽或人工终止）',
  ROLLED_BACK: '已回滚',
};

export const TIER_TEXT: Record<IssueSummary['governance_tier'], string> = {
  L1: 'L1 自适应',
  L2: 'L2 受控',
  L3: 'L3 权威',
};

const LEVEL_TEXT: Record<EvaluationLayer['level'], string> = {
  L1: 'L1 结构评估',
  L2: 'L2 知识事实评估',
  L3: 'L3 语义召回评估',
  L4: 'L4 端到端应用评估',
};

function FieldRows({ rows }: { rows: FieldRow[] }) {
  if (rows.length === 0) return <p className="status">服务端未提供字段。</p>;
  return (
    <dl className="anchors">
      {rows.map((row) => (
        <div key={row.label}>
          <dt>{row.label}</dt>
          <dd>{row.value}</dd>
        </div>
      ))}
    </dl>
  );
}

function PatchDiff({ operations }: { operations: PatchOperation[] }) {
  if (operations.length === 0) return <p>候选未声明 Patch 操作。</p>;
  return (
    <ol>
      {operations.map((operation, index) => (
        <li key={`${operation.op}-${index}`}>
          <span className="badge">{operation.op}</span> {operation.summary}
          {Object.keys(operation.attributes).length > 0 && (
            <FieldRows
              rows={Object.entries(operation.attributes).map(([label, value]) => ({
                label,
                value:
                  typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean'
                    ? String(value)
                    : JSON.stringify(value),
              }))}
            />
          )}
        </li>
      ))}
    </ol>
  );
}

function Transitions({ transitions }: { transitions: Transition[] }) {
  if (transitions.length === 0) return <p>服务端未返回状态历史。</p>;
  return (
    <ol>
      {transitions.map((transition, index) => (
        <li key={`${transition.state}-${transition.at}-${index}`}>
          <span className="badge">{transition.state}</span> {STATE_TEXT[transition.state]} · {transition.at} ·{' '}
          {transition.actor ?? '服务端未提供操作者'}
          {transition.reason ? ` · ${transition.reason}` : ''}
        </li>
      ))}
    </ol>
  );
}

function Evaluation({ layers }: { layers: EvaluationLayer[] }) {
  if (layers.length === 0) return <p>候选未附带分层评估。</p>;
  return (
    <ul className="details">
      {layers.map((layer) => (
        <li key={`${layer.level}-${layer.name}`}>
          <p className="detail-title">
            {LEVEL_TEXT[layer.level]} · {layer.name}
            <span className="badge">{layer.passed ? '通过' : '未通过'}</span>
          </p>
          <p>{layer.summary}</p>
          <FieldRows rows={layer.metrics} />
        </li>
      ))}
    </ul>
  );
}

function Predictions({ predictions }: { predictions: Prediction[] }) {
  if (predictions.length === 0) return <p>候选未声明可证伪预测。</p>;
  return (
    <ul className="details">
      {predictions.map((prediction, index) => (
        <li key={`${prediction.label}-${index}`}>
          <p className="detail-title">{prediction.label}</p>
          <FieldRows rows={prediction.fields} />
        </li>
      ))}
    </ul>
  );
}

function CandidateView({ candidate }: { candidate: Candidate }) {
  return (
    <>
      <dl className="anchors">
        <div>
          <dt>候选 ID</dt>
          <dd>{candidate.id}</dd>
        </div>
        <div>
          <dt>基线版本</dt>
          <dd>{candidate.base_version}</dd>
        </div>
        <div>
          <dt>候选版本</dt>
          <dd>{candidate.version}</dd>
        </div>
      </dl>

      <h4>Patch Diff</h4>
      <PatchDiff operations={candidate.patch} />

      <h4>证据</h4>
      {candidate.evidence.length === 0 ? (
        <p>候选未附带证据。</p>
      ) : (
        <ul className="details">
          {candidate.evidence.map((item) => (
            <li key={item.id}>
              <p className="detail-title">
                {item.title}
                <span className="identifier">（{item.id}）</span>
              </p>
              <p>{item.description}</p>
            </li>
          ))}
        </ul>
      )}

      <h4>影响面</h4>
      {candidate.impact.length === 0 ? (
        <p>服务端未返回受影响对象。</p>
      ) : (
        <ul className="details">
          {candidate.impact.map((item) => (
            <li key={item.id}>
              <span className="badge">{item.kind}</span> {item.label}
              <span className="identifier">（{item.id}）</span>
            </li>
          ))}
        </ul>
      )}

      <h4>可证伪预测</h4>
      <Predictions predictions={candidate.expected_improvements} />

      <h4>分层评估</h4>
      <Evaluation layers={candidate.evaluation} />

      <h4>审批记录</h4>
      {candidate.approval ? (
        <dl className="anchors">
          <div>
            <dt>结论</dt>
            <dd>{candidate.approval.decision}</dd>
          </div>
          <div>
            <dt>审批人</dt>
            <dd>{candidate.approval.actor}</dd>
          </div>
          <div>
            <dt>时间</dt>
            <dd>{candidate.approval.at}</dd>
          </div>
          <div>
            <dt>理由</dt>
            <dd>{candidate.approval.reason ?? '服务端未记录理由'}</dd>
          </div>
        </dl>
      ) : (
        <p>候选尚未产生审批记录。</p>
      )}
    </>
  );
}

export function GovernanceDetail({ issue }: { issue: IssueDetail }) {
  return (
    <div>
      <dl className="anchors">
        <div>
          <dt>工单 ID</dt>
          <dd>{issue.id}</dd>
        </div>
        <div>
          <dt>标题</dt>
          <dd>{issue.title}</dd>
        </div>
        <div>
          <dt>业务域</dt>
          <dd>{issue.domain}</dd>
        </div>
        <div>
          <dt>来源</dt>
          <dd>{issue.source}</dd>
        </div>
        <div>
          <dt>当前阶段</dt>
          <dd>
            {issue.state} · {STATE_TEXT[issue.state]}
          </dd>
        </div>
        <div>
          <dt>治理等级</dt>
          <dd>{TIER_TEXT[issue.governance_tier]}</dd>
        </div>
        <div>
          <dt>更新时间</dt>
          <dd>{issue.updated_at}</dd>
        </div>
        <div>
          <dt>状态版本</dt>
          <dd>{issue.revision}</dd>
        </div>
      </dl>

      <h4>原因</h4>
      <p>{issue.reason}</p>

      <h4>阶段与历史</h4>
      <Transitions transitions={issue.transitions} />

      <h4>候选</h4>
      {issue.candidate ? (
        <CandidateView candidate={issue.candidate} />
      ) : (
        <p>服务端未为该工单返回候选（candidate 为 null）。</p>
      )}
    </div>
  );
}
