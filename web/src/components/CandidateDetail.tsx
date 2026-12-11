import type {
  CandidateDetail as Candidate,
  GateEntry,
  MetricEntry,
  MetricSet,
} from '../evolution';
import { statusTone } from '../records';
import { EntryList, FieldRows } from './FieldRows';

type MetricRow = {
  key: string;
  label: string;
  predicted: MetricEntry | null;
  actual: MetricEntry | null;
};

type Cell = { text: string; missing: boolean };

/** 预测与实测按指标键配对；只在两侧都给出数值且单位一致时计算差值。 */
function pairMetrics(prediction: MetricSet, actual: MetricSet): MetricRow[] {
  const rows: MetricRow[] = [];
  const seen = new Set<string>();
  for (const metric of prediction.metrics) {
    seen.add(metric.key);
    rows.push({ key: metric.key, label: metric.label, predicted: metric, actual: null });
  }
  for (const metric of actual.metrics) {
    const row = rows.find((item) => item.key === metric.key);
    if (row) {
      row.actual = metric;
      continue;
    }
    if (seen.has(metric.key)) continue;
    seen.add(metric.key);
    rows.push({ key: metric.key, label: metric.label, predicted: null, actual: metric });
  }
  return rows;
}

function formatNumber(value: number): string {
  return String(Number(value.toFixed(6)));
}

function metricCell(metric: MetricEntry | null): Cell {
  if (!metric) return { text: '服务端未提供该指标', missing: true };
  if (metric.value === null) {
    return { text: `空值（${metric.status ?? '服务端未给出状态'}）`, missing: true };
  }
  const value = formatNumber(metric.value);
  return { text: metric.unit ? `${value} ${metric.unit}` : value, missing: false };
}

function deltaCell(predicted: MetricEntry | null, actual: MetricEntry | null): Cell {
  if (!predicted || !actual) return { text: '不可比较：缺少一侧指标', missing: true };
  if (predicted.value === null) {
    return { text: `不可比较：预测为空（${predicted.status ?? '服务端未给出状态'}）`, missing: true };
  }
  if (actual.value === null) {
    return { text: `不可比较：实测为空（${actual.status ?? '服务端未给出状态'}）`, missing: true };
  }
  if (predicted.unit !== actual.unit) {
    return {
      text: `不可比较：单位不一致（预测 ${predicted.unit || '无单位'}／实测 ${actual.unit || '无单位'}）`,
      missing: true,
    };
  }
  const delta = Number((actual.value - predicted.value).toFixed(6));
  const signed = `${delta > 0 ? '+' : ''}${delta}`;
  return { text: actual.unit ? `${signed} ${actual.unit}` : signed, missing: false };
}

function MetricSetNote({ label, set }: { label: string; set: MetricSet }) {
  return (
    <>
      <p className="status">
        {label}状态：{set.status ?? '服务端未给出'}
        {set.metrics.length === 0 ? '；服务端未提供结构化指标。' : '。'}
      </p>
      {set.rows.length > 0 && <FieldRows rows={set.rows} />}
    </>
  );
}

function MetricRows({ rows }: { rows: MetricRow[] }) {
  if (rows.length === 0) return <p className="status">服务端未提供可配对的指标。</p>;
  return (
    <table>
      <thead>
        <tr>
          <th scope="col">指标</th>
          <th scope="col">预测</th>
          <th scope="col">实测</th>
          <th scope="col">差值（实测 − 预测）</th>
        </tr>
      </thead>
      <tbody>
        {rows.map((row) => {
          const predicted = metricCell(row.predicted);
          const actual = metricCell(row.actual);
          const delta = deltaCell(row.predicted, row.actual);
          const extra = [...new Set([...(row.predicted?.rows ?? []), ...(row.actual?.rows ?? [])].map((item) => `${item.label}=${item.value}`))];
          return (
            <tr key={row.key}>
              <th scope="row">
                {row.label}
                {extra.length > 0 && <span className="status"> {extra.join('；')}</span>}
              </th>
              <td className={predicted.missing ? 'missing' : undefined}>{predicted.text}</td>
              <td className={actual.missing ? 'missing' : undefined}>{actual.text}</td>
              <td className={delta.missing ? 'missing' : undefined}>{delta.text}</td>
            </tr>
          );
        })}
      </tbody>
    </table>
  );
}

function GateItem({ gate }: { gate: GateEntry }) {
  return (
    <li>
      <p className="detail-title">
        {gate.id}
        <span className={`status-token tone-${statusTone(gate.status)}`}>{gate.status}</span>
      </p>
      <p>{gate.reason ?? '服务端未给出理由。'}</p>
      {gate.rows.length > 0 && <FieldRows rows={gate.rows} />}
    </li>
  );
}

export function CandidateDetail({
  candidate,
  onOpenRelease,
}: {
  candidate: Candidate;
  onOpenRelease?: (releaseId: string) => void;
}) {
  const releaseBundleId = candidate.release_bundle_id;
  const metricRows = pairMetrics(candidate.prediction, candidate.actual);
  const tiers: string[] = [];
  for (const gate of candidate.gates) {
    if (!tiers.includes(gate.tier)) tiers.push(gate.tier);
  }

  return (
    <div>
      <h4>{candidate.title}</h4>
      <dl className="anchors">
        <div>
          <dt>候选 ID</dt>
          <dd>{candidate.id}</dd>
        </div>
        <div>
          <dt>状态</dt>
          <dd>{candidate.status}</dd>
        </div>
        <div>
          <dt>业务域</dt>
          <dd className={candidate.domains.length === 0 ? 'missing' : undefined}>
            {candidate.domains.length > 0 ? candidate.domains.join('、') : '服务端未提供'}
          </dd>
        </div>
        <div>
          <dt>评测报告</dt>
          <dd className={candidate.report_ids.length === 0 ? 'missing' : undefined}>
            {candidate.report_ids.length > 0 ? candidate.report_ids.join('、') : '尚无评测报告'}
          </dd>
        </div>
        <div>
          <dt>发布包</dt>
          <dd className={releaseBundleId ? undefined : 'missing'}>
            {releaseBundleId ?? '未绑定发布包'}
            {releaseBundleId && onOpenRelease && (
              <>
                {' '}
                <button type="button" className="link" onClick={() => onOpenRelease(releaseBundleId)}>
                  在版本中心打开
                </button>
              </>
            )}
          </dd>
        </div>
      </dl>

      <h4>Pareto 候选（按题／域）</h4>
      <EntryList entries={candidate.pareto} emptyText="服务端未返回 Pareto 条目。" />

      <h4>首个偏离</h4>
      <EntryList entries={candidate.divergence} emptyText="服务端未提供首个偏离信息。" />

      <h4>预测与实测</h4>
      <MetricSetNote label="预测" set={candidate.prediction} />
      <MetricSetNote label="实测" set={candidate.actual} />
      <MetricRows rows={metricRows} />

      <h4>门控</h4>
      {candidate.gates.length === 0 ? (
        <p className="status">服务端未返回门控条目。</p>
      ) : (
        tiers.map((tier) => (
          <div key={tier}>
            <h5>门控层 {tier}</h5>
            <ul className="details">
              {candidate.gates
                .filter((gate) => gate.tier === tier)
                .map((gate) => (
                  <GateItem key={`${tier}-${gate.id}`} gate={gate} />
                ))}
            </ul>
          </div>
        ))
      )}
    </div>
  );
}
