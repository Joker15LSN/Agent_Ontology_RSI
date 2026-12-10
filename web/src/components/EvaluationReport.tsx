import type { EvaluationMetric, EvaluationRun, EvaluationSummary } from '../evaluations';

export const STATUS_TEXT: Record<EvaluationRun['status'], string> = {
  queued: '排队中',
  running: '运行中',
  succeeded: '已完成',
  failed: '已失败',
};

function formatPercent(ratio: number): string {
  return `${(ratio * 100).toFixed(1)}%`;
}

function formatDuration(ms: number): string {
  return `${Math.round(ms)} ms`;
}

function formatMetric(metric: EvaluationMetric): string {
  if (metric.value === null) return '服务端未提供';
  return metric.unit ? `${metric.value} ${metric.unit}` : String(metric.value);
}

function SummaryView({ summary }: { summary: EvaluationSummary }) {
  return (
    <>
      <dl className="anchors">
        <div>
          <dt>通过率</dt>
          <dd>{formatPercent(summary.pass_rate)}</dd>
        </div>
        <div>
          <dt>耗时</dt>
          <dd>{formatDuration(summary.duration_ms)}</dd>
        </div>
        <div>
          <dt>三种子通过率标准差</dt>
          <dd className={summary.pass_rate_stddev_pp === null ? 'missing' : undefined}>
            {summary.pass_rate_stddev_pp === null
              ? '服务端未提供'
              : `${summary.pass_rate_stddev_pp.toFixed(2)} pp`}
          </dd>
        </div>
      </dl>

      <h4>失败聚类</h4>
      {summary.failure_clusters.length === 0 ? (
        <p>服务端未报告失败聚类。</p>
      ) : (
        <ul>
          {summary.failure_clusters.map((cluster) => (
            <li key={cluster.label}>
              {cluster.label}：{cluster.count}
            </li>
          ))}
        </ul>
      )}

      <h4>可测指标</h4>
      {summary.metrics.length === 0 ? (
        <p>服务端未提供指标。</p>
      ) : (
        <table>
          <thead>
            <tr>
              <th scope="col">维度</th>
              <th scope="col">指标</th>
              <th scope="col">取值</th>
            </tr>
          </thead>
          <tbody>
            {summary.metrics.map((metric, index) => (
              <tr key={`${metric.dimension}-${metric.label}-${index}`}>
                <td>{metric.dimension}</td>
                <td>{metric.label}</td>
                <td>{formatMetric(metric)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </>
  );
}

export function EvaluationReport({ run }: { run: EvaluationRun }) {
  const total = Math.max(run.progress.total, 1);
  const completed = Math.min(run.progress.completed, total);
  return (
    <div>
      <dl className="anchors">
        <div>
          <dt>运行 ID</dt>
          <dd>{run.id}</dd>
        </div>
        <div>
          <dt>评测入口</dt>
          <dd>{run.option_id}</dd>
        </div>
        <div>
          <dt>状态</dt>
          <dd>{STATUS_TEXT[run.status]}</dd>
        </div>
        <div>
          <dt>进度</dt>
          <dd>
            {run.progress.completed} / {run.progress.total}
          </dd>
        </div>
        <div>
          <dt>数据快照</dt>
          <dd>{run.versions.snapshot}</dd>
        </div>
        <div>
          <dt>题库版本</dt>
          <dd>{run.versions.dataset}</dd>
        </div>
        <div>
          <dt>评测版本</dt>
          <dd>{run.versions.evaluation}</dd>
        </div>
        <div>
          <dt>模型版本</dt>
          <dd>{run.versions.model}</dd>
        </div>
        <div>
          <dt>种子</dt>
          <dd>{run.seeds.length > 0 ? run.seeds.join('、') : '服务端未提供'}</dd>
        </div>
      </dl>

      <progress value={completed} max={total} aria-label="评测进度" />

      {run.error && <p role="alert">{run.error}</p>}

      <h4>汇总报告</h4>
      {run.summary ? <SummaryView summary={run.summary} /> : <p>服务端尚未生成汇总报告。</p>}
    </div>
  );
}
