import { useMemo } from 'react';
import type { Relation, TermSummary } from '../ontology';

export const TRACK_TEXT: Record<TermSummary['track'], string> = {
  authoritative: '权威',
  adaptive: '自适应',
};

export type GraphNode = { id: string; label: string; term: TermSummary | null };

/**
 * 节点只来自服务端返回：术语摘要给出名称，关系端点给出 id。
 * 端点没有对应摘要时按 id 展示，不补名称、不推断可见性。
 */
export function buildNodes(terms: TermSummary[], relations: Relation[]): GraphNode[] {
  const nodes = new Map<string, GraphNode>();
  for (const term of terms) nodes.set(term.id, { id: term.id, label: term.name, term });
  for (const relation of relations) {
    for (const endpoint of [relation.source_id, relation.target_id]) {
      if (!nodes.has(endpoint)) nodes.set(endpoint, { id: endpoint, label: endpoint, term: null });
    }
  }
  return [...nodes.values()];
}

function shorten(text: string, max = 14): string {
  return text.length > max ? `${text.slice(0, max)}…` : text;
}

const WIDTH = 640;
const HEIGHT = 360;
const CENTER_X = WIDTH / 2;
const CENTER_Y = HEIGHT / 2;
const RADIUS = 120;
const NODE_RADIUS = 16;

export function OntologyGraph({
  nodes,
  relations,
  selectedId,
  onSelect,
}: {
  nodes: GraphNode[];
  relations: Relation[];
  selectedId: string;
  onSelect: (id: string) => void;
}) {
  const positions = useMemo(() => {
    const placed = new Map<string, { x: number; y: number }>();
    nodes.forEach((node, index) => {
      if (nodes.length === 1) {
        placed.set(node.id, { x: CENTER_X, y: CENTER_Y });
        return;
      }
      const angle = (2 * Math.PI * index) / nodes.length - Math.PI / 2;
      placed.set(node.id, {
        x: CENTER_X + RADIUS * Math.cos(angle),
        y: CENTER_Y + RADIUS * Math.sin(angle),
      });
    });
    return placed;
  }, [nodes]);

  // 同一对端点之间的多条关系按出现次序错开标签，避免重叠。
  const pairOrder = useMemo(() => {
    const counters = new Map<string, number>();
    return relations.map((relation) => {
      const pair = [relation.source_id, relation.target_id].sort().join('\u0000');
      const index = counters.get(pair) ?? 0;
      counters.set(pair, index + 1);
      return index;
    });
  }, [relations]);

  if (nodes.length === 0) return <p>服务端本次没有返回可见的节点。</p>;

  return (
    <>
      <svg
        className="graph"
        viewBox={`0 0 ${WIDTH} ${HEIGHT}`}
        role="presentation"
        aria-hidden="true"
        focusable="false"
      >
        {relations.map((relation, index) => {
          const from = positions.get(relation.source_id);
          const to = positions.get(relation.target_id);
          if (!from || !to) return null;
          const midX = (from.x + to.x) / 2;
          const midY = (from.y + to.y) / 2;
          const dx = to.x - from.x;
          const dy = to.y - from.y;
          const length = Math.hypot(dx, dy) || 1;
          const offset = (pairOrder[index] ?? 0) * 12;
          const labelX = midX + (-dy / length) * (10 + offset);
          const labelY = midY + (dx / length) * (10 + offset);
          return (
            <g key={relation.id}>
              <line
                className={`edge ${relation.track}`}
                x1={from.x}
                y1={from.y}
                x2={to.x}
                y2={to.y}
              />
              <text className="edge-label" x={labelX} y={labelY} textAnchor="middle">
                {shorten(relation.label, 12)}
              </text>
            </g>
          );
        })}

        {nodes.map((node) => {
          const position = positions.get(node.id);
          if (!position) return null;
          return (
            <g
              key={node.id}
              className={`node ${node.term?.track ?? 'unknown'}`}
              data-selected={node.id === selectedId ? 'true' : undefined}
              onClick={() => onSelect(node.id)}
            >
              <title>{`${node.label}（${node.id}）`}</title>
              <circle cx={position.x} cy={position.y} r={NODE_RADIUS} />
              <text x={position.x} y={position.y + NODE_RADIUS + 14} textAnchor="middle">
                {shorten(node.label)}
              </text>
            </g>
          );
        })}
      </svg>

      <h4>邻接列表</h4>
      <p className="status">
        邻接关系完全来自服务端返回，页面不重建也不推断可见范围；下方列表与图是同一份数据。
      </p>
      <ul className="adjacency">
        {nodes.map((node) => {
          const touching = relations.filter(
            (relation) => relation.source_id === node.id || relation.target_id === node.id,
          );
          return (
            <li key={node.id}>
              <button
                type="button"
                className="secondary"
                aria-current={node.id === selectedId ? 'true' : undefined}
                onClick={() => onSelect(node.id)}
              >
                {node.label}
                {node.term ? ` · ${TRACK_TEXT[node.term.track]}` : ' · 仅关系端点'}
                <span className="identifier">（{node.id}）</span>
              </button>
              {touching.length === 0 ? (
                <p className="status">服务端没有返回该节点的邻接关系。</p>
              ) : (
                <ul>
                  {touching.map((relation) => {
                    const other = relation.source_id === node.id ? relation.target_id : relation.source_id;
                    const direction = relation.source_id === node.id ? '指向' : '来自';
                    return (
                      <li key={relation.id}>
                        {direction}{' '}
                        <button type="button" className="link" onClick={() => onSelect(other)}>
                          {other}
                        </button>{' '}
                        · {relation.label}（{relation.type}，{TRACK_TEXT[relation.track]}）
                      </li>
                    );
                  })}
                </ul>
              )}
            </li>
          );
        })}
      </ul>
    </>
  );
}
