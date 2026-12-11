import { useMemo } from 'react';
import type { SemanticEvent } from '../api';
import {
  planWaves,
  readRunNarrative,
  type PlanEdge,
  type PlanNode,
  type RunVerdict,
} from '../runNarrative';

const WIDTH = 640;
const ROW_HEIGHT = 78;
const NODE_WIDTH = 140;
const NODE_HEIGHT = 34;

function shorten(text: string, max = 12): string {
  return text.length > max ? `${text.slice(0, max)}…` : text;
}

function verdictText(verdict: RunVerdict, checks: number, violations: number): string {
  switch (verdict) {
    case 'clean':
      return `口径核验：${checks} 条强制口径全部执行，未出现违规事件。`;
    case 'corrected':
      return `口径核验：发现 ${violations} 条违规，均已由服务端自动纠正。`;
    case 'blocked':
      return `口径核验未通过：${violations} 条违规没有自动纠正记录。`;
    case 'unchecked':
      return '本次没有口径核验事件，无法给出核验结论。';
  }
}

/** 节点位置只来自 nodes 的 depends_on 分层；图与下方可读文本是同一份数据。 */
function PlanDag({ nodes, edges }: { nodes: PlanNode[]; edges: PlanEdge[] }) {
  const waves = useMemo(() => planWaves(nodes), [nodes]);
  const height = Math.max(waves.length, 1) * ROW_HEIGHT + 24;
  const positions = useMemo(() => {
    const placed = new Map<string, { x: number; y: number }>();
    waves.forEach((wave, row) => {
      const gap = WIDTH / (wave.length + 1);
      wave.forEach((id, index) => {
        placed.set(id, { x: gap * (index + 1), y: row * ROW_HEIGHT + NODE_HEIGHT / 2 + 12 });
      });
    });
    return placed;
  }, [waves]);

  if (nodes.length === 0) return <p className="status">该计划事件没有携带可解析的节点。</p>;

  return (
    <>
      <svg
        className="graph"
        viewBox={`0 0 ${WIDTH} ${height}`}
        role="presentation"
        aria-hidden="true"
        focusable="false"
      >
        {edges.map((edge) => {
          const from = positions.get(edge.from);
          const to = positions.get(edge.to);
          if (!from || !to) return null;
          return (
            <line
              key={`${edge.from}->${edge.to}`}
              className="edge"
              x1={from.x}
              y1={from.y + NODE_HEIGHT / 2}
              x2={to.x}
              y2={to.y - NODE_HEIGHT / 2}
            />
          );
        })}
        {nodes.map((node) => {
          const position = positions.get(node.id);
          if (!position) return null;
          return (
            <g key={node.id} className="node">
              <title>{`${node.label}（${node.id}）`}</title>
              <rect
                x={position.x - NODE_WIDTH / 2}
                y={position.y - NODE_HEIGHT / 2}
                width={NODE_WIDTH}
                height={NODE_HEIGHT}
                rx={6}
              />
              <text x={position.x} y={position.y + 4} textAnchor="middle">
                {shorten(node.label)}
              </text>
            </g>
          );
        })}
      </svg>

      <ul className="adjacency">
        {nodes.map((node) => (
          <li key={node.id}>
            <span className="detail-title">{node.label}</span>
            <span className="identifier">（{node.id}）</span>
            <p className="status">
              依赖：{node.dependsOn.length > 0 ? node.dependsOn.join('、') : '无'}；状态：
              {node.state ?? '服务端未返回'}
            </p>
          </li>
        ))}
      </ul>
    </>
  );
}

export function RunNarrative({ events }: { events: SemanticEvent[] }) {
  const narrative = useMemo(() => readRunNarrative(events), [events]);
  const { plans, team, retries, ruleApplied, violations, verdict } = narrative;
  const hasNarrative =
    plans.length > 0 || team.length > 0 || retries.length > 0 || ruleApplied.length > 0 || violations.length > 0;

  return (
    <div className="narrative">
      {events.length === 0 && <p className="status">本次没有语义事件，规划、组队、重试与口径核验均无内容。</p>}

      {events.length > 0 && !hasNarrative && (
        <p className="status">本次事件里没有规划、组队、工具重试或口径核验事件。</p>
      )}

      {hasNarrative && (
        <p role={verdict === 'blocked' ? 'alert' : 'status'} className="verdict">
          {verdictText(verdict, ruleApplied.length, violations.length)}
        </p>
      )}

      {plans.length > 0 && (
        <>
          <h4>规划 DAG 与修订</h4>
          {plans.map((plan) => (
            <section key={plan.key}>
              <h5>
                {plan.kind === 'created' ? '计划创建' : '计划修订'}
                {plan.revision !== null ? ` · 第 ${plan.revision} 次` : ' · 服务端未返回 revision'}
                {plan.planId ? ` · ${plan.planId}` : ''}
              </h5>
              <p className="status">
                共 {plan.nodes.length} 个节点、{plan.edges.length} 条依赖边。
                {plan.reason ? ` 修订原因：${plan.reason}` : ''}
              </p>
              <PlanDag nodes={plan.nodes} edges={plan.edges} />
            </section>
          ))}
        </>
      )}

      {team.length > 0 && (
        <>
          <h4>组队</h4>
          <ul className="details">
            {team.map((spawn) => (
              <li key={spawn.key}>
                <p className="detail-title">{spawn.teamId ?? '服务端未返回 team_id'}</p>
                <p className="status">
                  角色：{spawn.roles.length > 0 ? spawn.roles.join('、') : '服务端未返回角色'}；业务域：
                  {spawn.domains.length > 0 ? spawn.domains.join('、') : '服务端未返回业务域'}
                </p>
                <p className="status">
                  权限继承：
                  {spawn.permissionInherited === null
                    ? '服务端未返回'
                    : spawn.permissionInherited
                      ? '继承主 Agent 权限'
                      : '未继承'}
                  ；治理规则：{spawn.policyRuleId ?? '服务端未返回'}
                </p>
                {spawn.members.length > 0 && (
                  <ul>
                    {spawn.members.map((member, index) => (
                      <li key={`${spawn.key}-member-${index}`}>
                        {member.name ?? '未命名成员'}
                        {member.role ? ` · ${member.role}` : ''}
                      </li>
                    ))}
                  </ul>
                )}
              </li>
            ))}
          </ul>
        </>
      )}

      {retries.length > 0 && (
        <>
          <h4>工具重试</h4>
          <ul className="details">
            {retries.map((retry) => (
              <li key={retry.key}>
                <p className="detail-title">{retry.tool ?? '服务端未返回工具名'}</p>
                <p className="status">
                  故障类型：{retry.errorType ?? '服务端未返回'}；第 {retry.attempt ?? '—'} 次尝试
                  {retry.maxAttempts !== null ? ` / 共 ${retry.maxAttempts} 次` : ''}
                  ；结果：
                  {retry.recovered === null ? '服务端未返回' : retry.recovered ? '已恢复' : '未恢复'}
                </p>
                {retry.reason && <p className="status">原因：{retry.reason}</p>}
                {retry.paramDiff.length > 0 && (
                  <ul>
                    {retry.paramDiff.map((row) => (
                      <li key={`${retry.key}-${row.label}`}>
                        {row.label}：{row.value}
                      </li>
                    ))}
                  </ul>
                )}
              </li>
            ))}
          </ul>
        </>
      )}

      {ruleApplied.length > 0 && (
        <>
          <h4>强制口径执行</h4>
          <ul className="details">
            {ruleApplied.map((entry) => (
              <li key={entry.key}>
                <p className="detail-title">{entry.constraintId ?? '服务端未返回 constraint_id'}</p>
                <p className="status">
                  是否按强制口径执行：
                  {entry.applied === null ? '服务端未返回' : entry.applied ? '是' : '否'}
                  {entry.detail ? `；${entry.detail}` : ''}
                </p>
              </li>
            ))}
          </ul>
        </>
      )}

      {violations.length > 0 && (
        <>
          <h4>阻断核验</h4>
          <ul className="details">
            {violations.map((violation) => (
              <li key={violation.key}>
                <p className="detail-title">{violation.checkId ?? '服务端未返回 check_id'}</p>
                <p className="status">
                  约束：{violation.constraintId ?? '服务端未返回'}；工具：{violation.tool ?? '服务端未返回'}；
                  级别：{violation.severity ?? '服务端未返回'}
                </p>
                <p className="status">
                  自动纠正：
                  {violation.autoRepaired === null
                    ? '服务端未返回'
                    : violation.autoRepaired
                      ? '已按强制口径重算'
                      : '未纠正'}
                  {violation.detail ? `；${violation.detail}` : ''}
                </p>
              </li>
            ))}
          </ul>
        </>
      )}
    </div>
  );
}
