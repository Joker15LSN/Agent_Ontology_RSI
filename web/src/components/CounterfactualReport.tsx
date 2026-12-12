import type {
  CounterfactualReport as Report,
  DiagnosisView,
  EffectRow,
  GateConclusion,
  Intervention,
  InterventionsView,
  MatrixCell,
  MatrixView,
} from '../counterfactual';
import { MATRIX_ANCHOR_FIELDS, PHASE_TEXT } from '../counterfactual';
import { statusTone } from '../records';
import { EntryList, FieldRows } from './FieldRows';

function formatSigned(value: number): string {
  const rounded = Number(value.toFixed(4));
  return `${rounded > 0 ? '+' : ''}${rounded}`;
}

function formatPp(value: number | null): string {
  return value === null ? '空值（服务端未提供）' : `${formatSigned(value)} pp`;
}

function formatInterval(low: number | null, high: number | null): string {
  if (low === null && high === null) return '服务端未提供置信区间';
  return `[${low === null ? '空值' : formatSigned(low)}, ${high === null ? '空值' : formatSigned(high)}] pp`;
}

function DiagnosisSection({ diagnosis }: { diagnosis: DiagnosisView }) {
  return (
    <>
      <EntryList entries={diagnosis.layers} emptyText="服务端未返回逐层判定条目。" />
      {diagnosis.rows.length > 0 && <FieldRows rows={diagnosis.rows} />}
    </>
  );
}

function InterventionsSection({ view }: { view: InterventionsView }) {
  if (view.items.length === 0) return <p className="status">服务端尚未生成干预证据（返回空数组）。</p>;
  const withRows = view.items.filter((item) => item.rows.length > 0);
  return (
    <>
      <table>
        <thead>
          <tr>
            <th scope="col">干预算子</th>
            <th scope="col">对应阶段</th>
            <th scope="col">结果</th>
            <th scope="col">获授权证据引用</th>
          </tr>
        </thead>
        <tbody>
          {view.items.map((item: Intervention, index: number) => (
            <tr key={`${item.operator ?? 'intervention'}-${index}`}>
              <th scope="row" className={item.operator ? undefined : 'missing'}>
                {item.operator ?? '服务端未提供'}
              </th>
              <td className={item.stage ? undefined : 'missing'}>{item.stage ?? '服务端未提供'}</td>
              <td className={item.result ? undefined : 'missing'}>{item.result ?? '服务端未提供'}</td>
              <td className={item.evidence.length > 0 ? undefined : 'missing'}>
                {item.evidence.length > 0 ? item.evidence.join('、') : '服务端未提供'}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
      {withRows.length > 0 && (
        <ul className="details">
          {withRows.map((item, index) => (
            <li key={`${item.operator ?? 'intervention'}-extra-${index}`}>
              <p className="detail-title">{item.operator ?? `干预 ${index + 1}`} 的其余字段</p>
              <FieldRows rows={item.rows} />
            </li>
          ))}
        </ul>
      )}
      {view.rows.length > 0 && <FieldRows rows={view.rows} />}
    </>
  );
}

function MatrixSection({ view }: { view: MatrixView }) {
  if (view.cells.length === 0) return <p className="status">服务端尚未生成四格回放矩阵（返回空数组）。</p>;
  const withRows = view.cells.filter((cell) => cell.rows.length > 0);
  return (
    <>
      <table>
        <thead>
          <tr>
            <th scope="col">版本锚点与得分</th>
            {view.cells.map((cell: MatrixCell) => (
              <th key={cell.key} scope="col">
                {cell.key}
                {cell.label ? ` · ${cell.label}` : ''}
                {cell.status && (
                  <span className={`status-token tone-${statusTone(cell.status)}`}>{cell.status}</span>
                )}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {MATRIX_ANCHOR_FIELDS.map((field) => (
            <tr key={field.key}>
              <th scope="row">{field.label}</th>
              {view.cells.map((cell) => {
                const anchor = cell.anchors.find((item) => item.key === field.key);
                return (
                  <td key={cell.key} className={anchor?.missing ? 'missing' : undefined}>
                    {anchor?.text ?? '服务端未提供'}
                  </td>
                );
              })}
            </tr>
          ))}
        </tbody>
      </table>
      {withRows.length > 0 && (
        <ul className="details">
          {withRows.map((cell) => (
            <li key={`${cell.key}-extra`}>
              <p className="detail-title">格 {cell.key} 的其余字段</p>
              <FieldRows rows={cell.rows} />
            </li>
          ))}
        </ul>
      )}
      {view.rows.length > 0 && <FieldRows rows={view.rows} />}
    </>
  );
}

function EffectsSection({ rows }: { rows: EffectRow[] }) {
  return (
    <table>
      <thead>
        <tr>
          <th scope="col">指标</th>
          <th scope="col">点估计</th>
          <th scope="col">95% 置信区间</th>
        </tr>
      </thead>
      <tbody>
        {rows.map((row) => (
          <tr key={row.key}>
            <th scope="row">{row.label}</th>
            <td className={row.value === null ? 'missing' : undefined}>{formatPp(row.value)}</td>
            <td className={row.low === null && row.high === null ? 'missing' : undefined}>
              {formatInterval(row.low, row.high)}
            </td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

function GateSection({ gate, note }: { gate: GateConclusion | null; note: string | null }) {
  if (gate === null) {
    return (
      <p className="status">
        服务端未出具门控结论{note ? `：${note}` : '。'}
      </p>
    );
  }
  // `not_run` 只表示服务端还没算过门控：按原值展示并明说尚未出具放行结论，不从空值推断放行。
  const pending = gate.conclusion?.trim().toLowerCase() === 'not_run';
  return (
    <>
      <p className="detail-title">
        服务端结论
        <span className={`status-token tone-${statusTone(gate.conclusion)}`}>
          {gate.conclusion ?? '未给出结论字段'}
        </span>
      </p>
      {pending && (
        <p className="status">
          服务端尚未出具放行结论（服务端取值 {gate.conclusion}）；页面不从空值推断放行。
          {note ? `说明：${note}` : ''}
        </p>
      )}
      {gate.reasons.length > 0 ? (
        <ul>
          {gate.reasons.map((reason, index) => (
            <li key={`${reason}-${index}`}>{reason}</li>
          ))}
        </ul>
      ) : (
        !pending && <p className="status">服务端未给出理由。</p>
      )}
      {gate.rows.length > 0 && <FieldRows rows={gate.rows} />}
    </>
  );
}

export function CounterfactualReport({ report }: { report: Report }) {
  return (
    <div>
      <dl className="anchors">
        <div>
          <dt>运行 ID</dt>
          <dd>{report.id}</dd>
        </div>
        <div>
          <dt>预置故障</dt>
          <dd>{report.case_id}</dd>
        </div>
        <div>
          <dt>状态</dt>
          <dd>
            {PHASE_TEXT[report.phase]}（服务端取值 {report.status}）
          </dd>
        </div>
        <div>
          <dt>服务端说明</dt>
          <dd className={report.message ? undefined : 'missing'}>{report.message ?? '服务端未给出说明'}</dd>
        </div>
      </dl>

      <h4>七层诊断</h4>
      {report.diagnosis === null ? (
        <p className="status">服务端尚未生成七层诊断。</p>
      ) : (
        <DiagnosisSection diagnosis={report.diagnosis} />
      )}

      <h4>Oracle 干预证据</h4>
      {report.interventions === null ? (
        <p className="status">服务端尚未生成干预证据。</p>
      ) : (
        <InterventionsSection view={report.interventions} />
      )}

      <h4>A/B/C/D 四格回放</h4>
      {report.matrix === null ? (
        <p className="status">服务端尚未生成四格回放矩阵。</p>
      ) : (
        <MatrixSection view={report.matrix} />
      )}

      <h4>独立效应、交互项与总增益（pp）</h4>
      {report.effects === null ? (
        <p className="status">服务端尚未生成效应分解与置信区间。</p>
      ) : (
        <>
          <EffectsSection rows={report.effects.rows} />
          {report.effects.extra.length > 0 && <FieldRows rows={report.effects.extra} />}
        </>
      )}

      <h4>服务端门控结论</h4>
      <GateSection gate={report.gate} note={report.gate_note} />

      {report.extra.length > 0 && (
        <>
          <h4>其他服务端字段</h4>
          <FieldRows rows={report.extra} />
        </>
      )}
    </div>
  );
}
