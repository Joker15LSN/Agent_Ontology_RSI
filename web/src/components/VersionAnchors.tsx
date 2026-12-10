import { VERSION_ANCHORS, type TraceEnvelope } from '../api';

export function VersionAnchors({ envelope }: { envelope: TraceEnvelope }) {
  return (
    <dl className="anchors">
      {VERSION_ANCHORS.map((anchor) => {
        const value = envelope[anchor.key];
        return (
          <div key={anchor.key}>
            <dt>{anchor.label}</dt>
            <dd className={value ? undefined : 'missing'}>{value ?? '缺失'}</dd>
          </div>
        );
      })}
    </dl>
  );
}
