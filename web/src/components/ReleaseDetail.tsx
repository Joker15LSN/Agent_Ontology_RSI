import type { ReleaseDetail as Release } from '../releases';
import { EntryList, FieldRows } from './FieldRows';

export function ReleaseDetail({ release }: { release: Release }) {
  return (
    <div>
      <dl className="anchors">
        <div>
          <dt>发布包 ID</dt>
          <dd>{release.id}</dd>
        </div>
        <div>
          <dt>状态</dt>
          <dd>{release.status}</dd>
        </div>
        <div>
          <dt>状态版本</dt>
          <dd>{release.revision}</dd>
        </div>
        <div>
          <dt>流量权重</dt>
          <dd>{release.weight_percent}%</dd>
        </div>
        <div>
          <dt>服务端授权动作</dt>
          <dd className={release.allowed_actions.length === 0 ? 'missing' : undefined}>
            {release.allowed_actions.length > 0 ? release.allowed_actions.join('、') : '无'}
          </dd>
        </div>
      </dl>

      <h4>版本锚点</h4>
      {release.anchors.length === 0 ? (
        <p className="status">服务端未返回版本锚点。</p>
      ) : (
        <FieldRows rows={release.anchors} />
      )}

      <h4>兼容性</h4>
      {release.compatibility === null ? (
        <p className="missing">服务端本次未提供兼容性结论，请刷新详情读取。</p>
      ) : (
        <EntryList entries={release.compatibility} emptyText="服务端未提供兼容性结论。" />
      )}

      <h4>审批</h4>
      <EntryList entries={release.approvals} emptyText="服务端未返回审批记录。" />

      <h4>审计</h4>
      <EntryList entries={release.audit} emptyText="服务端未返回审计轨迹。" />
    </div>
  );
}
