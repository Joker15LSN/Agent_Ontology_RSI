import { statusTone, type Entry, type FieldRow } from '../records';

const TONE_ROW_LABELS = new Set([
  'status',
  'state',
  'result',
  'outcome',
  'verdict',
  'compatible',
  'passed',
]);

/** 只对状态类取值着色：服务端原样给出的状态，页面不推导结论。 */
function rowClassName(row: FieldRow): string | undefined {
  return TONE_ROW_LABELS.has(row.label.toLowerCase()) ? `tone-${statusTone(row.value)}` : undefined;
}

export function FieldRows({ rows }: { rows: FieldRow[] }) {
  if (rows.length === 0) return <p className="status">服务端未提供字段。</p>;
  return (
    <dl className="anchors">
      {rows.map((row) => (
        <div key={row.label}>
          <dt>{row.label}</dt>
          <dd className={rowClassName(row)}>{row.value}</dd>
        </div>
      ))}
    </dl>
  );
}

export function EntryList({
  entries,
  emptyText,
}: {
  entries: Entry[];
  emptyText: string;
}) {
  if (entries.length === 0) return <p className="status">{emptyText}</p>;
  return (
    <ul className="details">
      {entries.map((entry, index) => (
        <li key={`${entry.label}-${index}`}>
          <p className="detail-title">{entry.label}</p>
          <FieldRows rows={entry.rows} />
        </li>
      ))}
    </ul>
  );
}
