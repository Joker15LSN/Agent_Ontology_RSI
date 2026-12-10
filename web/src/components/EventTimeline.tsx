import type { SemanticEvent } from '../api';

export function EventTimeline({ events }: { events: SemanticEvent[] }) {
  if (events.length === 0) return <p>暂无事件。</p>;
  return (
    <ol>
      {events.map((event, index) => (
        <li key={`${event.name}-${index}`}>
          <details>
            <summary>
              <code>{event.name}</code>
            </summary>
            <pre>{JSON.stringify(event.payload, null, 2)}</pre>
          </details>
        </li>
      ))}
    </ol>
  );
}
