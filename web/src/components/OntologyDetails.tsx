import type { Detail, Relation, TermSummary } from '../ontology';
import { TRACK_TEXT } from './OntologyGraph';

function renderValue(value: unknown): string {
  if (typeof value === 'string') return value;
  if (value === null || value === undefined) return '—';
  return JSON.stringify(value);
}

function DetailList({
  heading,
  details,
  nodeId,
}: {
  heading: string;
  details: Detail[];
  nodeId: string;
}) {
  return (
    <>
      <h4>{heading}</h4>
      {details.length === 0 ? (
        <p>服务端本次没有返回{heading}。</p>
      ) : (
        <ul className="details">
          {details.map((detail) => {
            const related = detail.target_ids.includes(nodeId);
            return (
              <li key={detail.id}>
                <p className="detail-title">
                  {detail.title}
                  {related && <span className="badge">作用于当前节点</span>}
                </p>
                <dl className="anchors">
                  <div>
                    <dt>ID</dt>
                    <dd>{detail.id}</dd>
                  </div>
                  <div>
                    <dt>轨道</dt>
                    <dd>{detail.track ? TRACK_TEXT[detail.track] : '服务端未提供'}</dd>
                  </div>
                  <div>
                    <dt>作用对象</dt>
                    <dd>{detail.target_ids.length > 0 ? detail.target_ids.join('、') : '服务端未提供'}</dd>
                  </div>
                  {detail.source_uri && (
                    <div>
                      <dt>来源</dt>
                      <dd>{detail.source_uri}</dd>
                    </div>
                  )}
                </dl>
                <p>{detail.description}</p>
                {Object.keys(detail.attributes).length > 0 && (
                  <dl className="anchors">
                    {Object.entries(detail.attributes).map(([key, value]) => (
                      <div key={key}>
                        <dt>{key}</dt>
                        <dd>{renderValue(value)}</dd>
                      </div>
                    ))}
                  </dl>
                )}
              </li>
            );
          })}
        </ul>
      )}
    </>
  );
}

export function OntologyDetails({
  nodeId,
  terms,
  relations,
  mappings,
  constraints,
  evidence,
}: {
  nodeId: string;
  terms: TermSummary[];
  relations: Relation[];
  mappings: Detail[];
  constraints: Detail[];
  evidence: Detail[];
}) {
  const term = terms.find((item) => item.id === nodeId) ?? null;
  const touching = relations.filter(
    (relation) => relation.source_id === nodeId || relation.target_id === nodeId,
  );

  return (
    <div>
      <h4>节点详情</h4>
      {!nodeId && <p>在图或邻接列表中选择一个节点查看详情。</p>}
      {nodeId && !term && (
        <p>
          服务端本次没有返回 id 为 {nodeId} 的术语摘要，页面只展示关系端点 id，不推断名称与权限。
        </p>
      )}
      {nodeId && term && (
        <dl className="anchors">
          <div>
            <dt>名称</dt>
            <dd>{term.name}</dd>
          </div>
          <div>
            <dt>ID</dt>
            <dd>{term.id}</dd>
          </div>
          <div>
            <dt>业务域</dt>
            <dd>{term.domain}</dd>
          </div>
          <div>
            <dt>类别</dt>
            <dd>{term.kind}</dd>
          </div>
          <div>
            <dt>轨道</dt>
            <dd>{TRACK_TEXT[term.track]}</dd>
          </div>
          <div>
            <dt>别名</dt>
            <dd>{term.aliases.length > 0 ? term.aliases.join('、') : '服务端未提供'}</dd>
          </div>
          <div>
            <dt>描述</dt>
            <dd>{term.description ?? '服务端未提供'}</dd>
          </div>
          <div>
            <dt>相关性分值</dt>
            <dd>{term.score === null ? '服务端未提供' : term.score}</dd>
          </div>
          <div>
            <dt>可见邻接数</dt>
            <dd>{touching.length}</dd>
          </div>
        </dl>
      )}

      {nodeId && (
        <>
          <DetailList heading="Mapping" details={mappings} nodeId={nodeId} />
          <DetailList heading="Constraint" details={constraints} nodeId={nodeId} />
          <DetailList heading="Evidence" details={evidence} nodeId={nodeId} />
        </>
      )}
    </div>
  );
}
