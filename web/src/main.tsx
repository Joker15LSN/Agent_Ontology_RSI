import { useState } from 'react';
import { createRoot } from 'react-dom/client';
import './styles.css';

type Trajectory = {
  envelope: {
    trace_id: string;
    'enterprise.release_bundle_id': string;
    'enterprise.data_snapshot': string;
  };
  events: { name: string; payload: Record<string, unknown> }[];
};

function App() {
  const [trace, setTrace] = useState<Trajectory | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');

  async function loadTrace() {
    setLoading(true);
    setError('');
    try {
      const response = await fetch('/api/demo/trace');
      if (!response.ok) {
        throw new Error(`读取失败（HTTP ${response.status}）`);
      }
      const trajectory: Trajectory = await response.json();
      setTrace(trajectory);
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : '无法加载演示轨迹');
    } finally {
      setLoading(false);
    }
  }

  return (
    <main>
      <header>
        <h1>Agent Ontology RSI</h1>
        <p>查看合成会话的发布版本、数据快照与语义事件。</p>
        <button onClick={loadTrace} disabled={loading}>
          {loading ? '正在读取…' : '查看演示轨迹'}
        </button>
      </header>

      {error && <p role="alert">{error}</p>}
      {trace && (
        <section aria-labelledby="trace-heading" aria-live="polite">
          <h2 id="trace-heading">会话轨迹</h2>
          <dl>
            <div><dt>发布包</dt><dd>{trace.envelope['enterprise.release_bundle_id']}</dd></div>
            <div><dt>数据快照</dt><dd>{trace.envelope['enterprise.data_snapshot']}</dd></div>
            <div><dt>Trace ID</dt><dd>{trace.envelope.trace_id}</dd></div>
          </dl>
          <ol>
            {trace.events.map((event, index) => (
              <li key={index}>
                <details>
                  <summary><code>{event.name}</code></summary>
                  <pre>{JSON.stringify(event.payload, null, 2)}</pre>
                </details>
              </li>
            ))}
          </ol>
        </section>
      )}
    </main>
  );
}

createRoot(document.getElementById('root')!).render(<App />);
