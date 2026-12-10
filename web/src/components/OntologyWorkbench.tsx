import { useEffect, useRef, useState } from 'react';
import { describeError } from '../http';
import {
  openOntologySession,
  type BrowseQuery,
  type BrowseResult,
  type OntologyManifest,
  type OntologySession,
  type ResolveResult,
  type TemporalSelection,
} from '../ontology';
import { OntologyDetails } from './OntologyDetails';
import { OntologyGraph, TRACK_TEXT, buildNodes } from './OntologyGraph';

type PanelStatus = 'idle' | 'loading' | 'ready' | 'failed';
type Panel<T> = { status: PanelStatus; data: T | null; message: string };

type SlotName = 'manifest' | 'browse' | 'resolve';
type Slot = { seq: number; controller: AbortController | null };

function idlePanel<T>(): Panel<T> {
  return { status: 'idle', data: null, message: '' };
}

function parsePositiveInteger(raw: string): number | null {
  const trimmed = raw.trim();
  if (!/^\d+$/.test(trimmed)) return null;
  const value = Number(trimmed);
  return value >= 1 ? value : null;
}

function SliceView({ version, slice }: { version: string; slice: { as_of: string; known_at: string } }) {
  return (
    <dl className="anchors">
      <div>
        <dt>服务端版本</dt>
        <dd>{version}</dd>
      </div>
      <div>
        <dt>业务生效时间 as_of</dt>
        <dd>{slice.as_of}</dd>
      </div>
      <div>
        <dt>系统记录时间 known_at</dt>
        <dd>{slice.known_at}</dd>
      </div>
    </dl>
  );
}

export function OntologyWorkbench() {
  const [draft, setDraft] = useState('');
  const [connected, setConnected] = useState(false);
  const [asOf, setAsOf] = useState('');
  const [knownAt, setKnownAt] = useState('');
  const [manifest, setManifest] = useState<Panel<OntologyManifest>>(idlePanel);
  const [browse, setBrowse] = useState<Panel<BrowseResult>>(idlePanel);
  const [resolve, setResolve] = useState<Panel<ResolveResult>>(idlePanel);
  const [query, setQuery] = useState('');
  const [domain, setDomain] = useState('');
  const [kind, setKind] = useState('');
  const [limit, setLimit] = useState('10');
  const [browseMessage, setBrowseMessage] = useState('');
  const [hasSearched, setHasSearched] = useState(false);
  const [rootId, setRootId] = useState('');
  const [depth, setDepth] = useState('1');
  const [includeMappings, setIncludeMappings] = useState(true);
  const [includeConstraints, setIncludeConstraints] = useState(true);
  const [includeEvidence, setIncludeEvidence] = useState(false);
  const [resolveMessage, setResolveMessage] = useState('');
  const [nodeId, setNodeId] = useState('');

  const sessionRef = useRef<OntologySession | null>(null);
  const slots = useRef<Record<SlotName, Slot>>({
    manifest: { seq: 0, controller: null },
    browse: { seq: 0, controller: null },
    resolve: { seq: 0, controller: null },
  });

  useEffect(
    () => () => {
      for (const slot of Object.values(slots.current)) {
        slot.controller?.abort();
        slot.controller = null;
        slot.seq += 1;
      }
    },
    [],
  );

  // 每次请求占用一个序号：中止在途请求并让迟到响应失效，避免旧切片覆盖最新切片。
  function begin(name: SlotName): { signal: AbortSignal; current: () => boolean } {
    const slot = slots.current[name];
    slot.controller?.abort();
    const controller = new AbortController();
    slot.controller = controller;
    slot.seq += 1;
    const seq = slot.seq;
    return {
      signal: controller.signal,
      current: () => slot.seq === seq && !controller.signal.aborted,
    };
  }

  function cancelAll() {
    for (const slot of Object.values(slots.current)) {
      slot.controller?.abort();
      slot.controller = null;
      slot.seq += 1;
    }
  }

  function temporal(): TemporalSelection {
    return { asOf, knownAt };
  }

  function resetIdentityState() {
    cancelAll();
    sessionRef.current = null;
    setManifest(idlePanel);
    setBrowse(idlePanel);
    setResolve(idlePanel);
    setAsOf('');
    setKnownAt('');
    setQuery('');
    setDomain('');
    setKind('');
    setLimit('10');
    setBrowseMessage('');
    setHasSearched(false);
    setRootId('');
    setDepth('1');
    setIncludeMappings(true);
    setIncludeConstraints(true);
    setIncludeEvidence(false);
    setResolveMessage('');
    setNodeId('');
  }

  async function loadManifest(session: OntologySession, selection: TemporalSelection) {
    const { signal, current } = begin('manifest');
    setManifest({ status: 'loading', data: null, message: '' });
    try {
      const data = await session.readManifest(selection, signal);
      if (!current()) return;
      setManifest({ status: 'ready', data, message: '' });
    } catch (cause) {
      if (!current()) return;
      setManifest({ status: 'failed', data: null, message: describeError(cause) });
    }
  }

  async function loadBrowse(session: OntologySession, params: BrowseQuery) {
    const { signal, current } = begin('browse');
    setBrowse({ status: 'loading', data: null, message: '' });
    try {
      const data = await session.browse(params, signal);
      if (!current()) return;
      setBrowse({ status: 'ready', data, message: '' });
    } catch (cause) {
      if (!current()) return;
      setBrowse({ status: 'failed', data: null, message: describeError(cause) });
    }
  }

  async function loadResolve(
    session: OntologySession,
    conceptId: string,
    selection: TemporalSelection = temporal(),
  ) {
    const parsedDepth = parsePositiveInteger(depth);
    if (parsedDepth === null) {
      setResolveMessage('遍历深度必须是 1 或更大的整数。');
      return;
    }
    const { signal, current } = begin('resolve');
    setResolveMessage('');
    setResolve({ status: 'loading', data: null, message: '' });
    try {
      const data = await session.resolve(
        {
          conceptIds: [conceptId],
          depth: parsedDepth,
          includeMappings,
          includeConstraints,
          includeEvidence,
          ...selection,
        },
        signal,
      );
      if (!current()) return;
      setResolve({ status: 'ready', data, message: '' });
      setNodeId((selected) =>
        selected && data.terms.some((term) => term.id === selected) ? selected : conceptId,
      );
    } catch (cause) {
      if (!current()) return;
      setResolve({ status: 'failed', data: null, message: describeError(cause) });
    }
  }

  function connect(credential: string) {
    resetIdentityState();
    const session = openOntologySession(credential);
    sessionRef.current = session;
    setConnected(true);
    void loadManifest(session, { asOf: '', knownAt: '' });
  }

  function clearIdentity() {
    resetIdentityState();
    setConnected(false);
    setDraft('');
  }

  function readBrowseQuery(): BrowseQuery | null {
    const trimmed = query.trim();
    if (!trimmed) {
      setBrowseMessage('请输入检索词。');
      return null;
    }
    const parsedLimit = parsePositiveInteger(limit);
    if (parsedLimit === null) {
      setBrowseMessage('返回条数必须是 1 或更大的整数。');
      return null;
    }
    setBrowseMessage('');
    return {
      q: trimmed,
      limit: parsedLimit,
      domain: domain || undefined,
      kind: kind || undefined,
    };
  }

  function submitSearch() {
    const session = sessionRef.current;
    if (!session) return;
    const params = readBrowseQuery();
    if (!params) return;
    setHasSearched(true);
    void loadBrowse(session, { ...params, ...temporal() });
  }

  function openConcept(conceptId: string) {
    const session = sessionRef.current;
    if (!session) return;
    setRootId(conceptId);
    setNodeId(conceptId);
    void loadResolve(session, conceptId);
  }

  function applyTemporal() {
    const session = sessionRef.current;
    if (!session) return;
    void loadManifest(session, temporal());
    if (hasSearched) submitSearch();
    if (rootId) void loadResolve(session, rootId);
  }

  const nodes = resolve.data ? buildNodes(resolve.data.terms, resolve.data.relations) : [];

  return (
    <section aria-labelledby="ontology-heading">
      <h2 id="ontology-heading">本体语义浏览</h2>
      <p>
        凭据只用于本页面向同源本体接口发起授权请求，不写入源码、URL 或持久化存储；可见范围、版本与时态切片都由服务端判定并返回。
      </p>

      <form
        onSubmit={(event) => {
          event.preventDefault();
          connect(draft);
        }}
      >
        <div className="field">
          <label htmlFor="ontology-credential">Demo 凭据</label>
          <input
            id="ontology-credential"
            type="password"
            autoComplete="off"
            value={draft}
            onChange={(event) => setDraft(event.target.value)}
            placeholder="README 提供的 Demo 凭据，留空则为匿名访问"
          />
        </div>
        <button type="submit">连接身份</button>
        <button type="button" className="secondary" onClick={clearIdentity} disabled={!connected}>
          清除身份
        </button>
      </form>

      {!connected && <p>尚未连接身份。输入 Demo 凭据后连接，或留空验证匿名访问。</p>}

      <h3>时态切片</h3>
      <p className="status">
        业务生效时间与系统记录时间分别选择；页面按服务端返回的 version 与 slice 展示，不自行推算。
      </p>
      <form
        onSubmit={(event) => {
          event.preventDefault();
          applyTemporal();
        }}
      >
        <div className="field">
          <label htmlFor="as-of">业务生效时间 as_of</label>
          <input
            id="as-of"
            value={asOf}
            onChange={(event) => setAsOf(event.target.value)}
            placeholder="ISO8601，如 2026-06-30T00:00:00+00:00"
          />
        </div>
        <div className="field">
          <label htmlFor="known-at">系统记录时间 known_at</label>
          <input
            id="known-at"
            value={knownAt}
            onChange={(event) => setKnownAt(event.target.value)}
            placeholder="ISO8601，如 2026-12-11T00:00:00+00:00"
          />
        </div>
        <button type="submit" disabled={!connected}>
          应用时态并刷新
        </button>
        <button
          type="button"
          className="secondary"
          disabled={!connected || (!asOf && !knownAt)}
          onClick={() => {
            setAsOf('');
            setKnownAt('');
            const session = sessionRef.current;
            if (!session) return;
            const cleared: TemporalSelection = { asOf: '', knownAt: '' };
            void loadManifest(session, cleared);
            const params = readBrowseQuery();
            if (params) void loadBrowse(session, params);
            if (rootId) void loadResolve(session, rootId, cleared);
          }}
        >
          清除时态
        </button>
      </form>

      <h3>授权范围</h3>
      {manifest.status === 'idle' && <p>连接身份后显示服务端返回的授权业务域、类别与推荐入口。</p>}
      {manifest.status === 'loading' && <p role="status">正在读取授权范围…</p>}
      {manifest.status === 'failed' && (
        <p role="alert">
          {manifest.message}{' '}
          <button
            type="button"
            className="secondary"
            onClick={() => {
              const session = sessionRef.current;
              if (session) void loadManifest(session, temporal());
            }}
          >
            重试
          </button>
        </p>
      )}
      {manifest.status === 'ready' && manifest.data && (
        <div aria-busy={false}>
          <SliceView version={manifest.data.version} slice={manifest.data.slice} />
          <h4>业务域</h4>
          {manifest.data.domains.length === 0 ? (
            <p>服务端未向当前身份返回业务域。</p>
          ) : (
            <ul className="chips">
              {manifest.data.domains.map((entry) => (
                <li key={entry.id}>
                  {entry.label}（{entry.id}）
                </li>
              ))}
            </ul>
          )}
          <h4>类别</h4>
          {manifest.data.kinds.length === 0 ? (
            <p>服务端未向当前身份返回类别。</p>
          ) : (
            <ul className="chips">
              {manifest.data.kinds.map((entry) => (
                <li key={entry.id}>
                  {entry.label}（{entry.id}）
                </li>
              ))}
            </ul>
          )}
          <h4>推荐入口</h4>
          {manifest.data.featured.length === 0 ? (
            <p>服务端未返回推荐入口。</p>
          ) : (
            <ul className="runs">
              {manifest.data.featured.map((term) => (
                <li key={term.id}>
                  <button
                    type="button"
                    className="secondary"
                    aria-current={term.id === rootId ? 'true' : undefined}
                    onClick={() => openConcept(term.id)}
                  >
                    {term.name} · {term.domain} · {term.kind} · {TRACK_TEXT[term.track]}
                    <span className="identifier">（{term.id}）</span>
                  </button>
                </li>
              ))}
            </ul>
          )}
        </div>
      )}

      <h3>搜索与筛选</h3>
      <form
        onSubmit={(event) => {
          event.preventDefault();
          submitSearch();
        }}
      >
        <div className="field">
          <label htmlFor="ontology-query">检索词</label>
          <input
            id="ontology-query"
            value={query}
            onChange={(event) => setQuery(event.target.value)}
            placeholder="术语名称或别名"
          />
        </div>
        <div className="field">
          <label htmlFor="ontology-domain">业务域</label>
          <select id="ontology-domain" value={domain} onChange={(event) => setDomain(event.target.value)}>
            <option value="">全部授权业务域</option>
            {(manifest.data?.domains ?? []).map((entry) => (
              <option key={entry.id} value={entry.id}>
                {entry.label}
              </option>
            ))}
          </select>
        </div>
        <div className="field">
          <label htmlFor="ontology-kind">类别</label>
          <select id="ontology-kind" value={kind} onChange={(event) => setKind(event.target.value)}>
            <option value="">全部授权类别</option>
            {(manifest.data?.kinds ?? []).map((entry) => (
              <option key={entry.id} value={entry.id}>
                {entry.label}
              </option>
            ))}
          </select>
        </div>
        <div className="field">
          <label htmlFor="ontology-limit">返回条数</label>
          <input
            id="ontology-limit"
            inputMode="numeric"
            value={limit}
            onChange={(event) => setLimit(event.target.value)}
          />
        </div>
        <button type="submit" disabled={!connected}>
          搜索
        </button>
      </form>
      {browseMessage && <p role="alert">{browseMessage}</p>}

      {browse.status === 'idle' && <p>连接身份后按授权范围检索术语。</p>}
      {browse.status === 'loading' && <p role="status">正在检索…</p>}
      {browse.status === 'failed' && (
        <p role="alert">
          {browse.message}{' '}
          <button type="button" className="secondary" onClick={submitSearch}>
            重试
          </button>
        </p>
      )}
      {browse.status === 'ready' && browse.data && (
        <div>
          <SliceView version={browse.data.version} slice={browse.data.slice} />
          {browse.data.results.length === 0 ? (
            <p>服务端在当前切片下没有返回结果。</p>
          ) : (
            <ul className="runs">
              {browse.data.results.map((term) => (
                <li key={term.id}>
                  <button
                    type="button"
                    className="secondary"
                    aria-current={term.id === rootId ? 'true' : undefined}
                    onClick={() => openConcept(term.id)}
                  >
                    {term.name} · {term.domain} · {term.kind} · {TRACK_TEXT[term.track]}
                    {term.score !== null ? ` · 分值 ${term.score}` : ''}
                    <span className="identifier">（{term.id}）</span>
                  </button>
                  <p className="status">
                    {term.description ?? '服务端未提供描述'}
                    {term.aliases.length > 0 ? ` ｜ 别名：${term.aliases.join('、')}` : ''}
                  </p>
                </li>
              ))}
            </ul>
          )}
        </div>
      )}

      <h3>邻接图与详情</h3>
      <form
        onSubmit={(event) => {
          event.preventDefault();
          const session = sessionRef.current;
          if (session && rootId) void loadResolve(session, rootId);
        }}
      >
        <div className="field">
          <label htmlFor="ontology-root">根概念</label>
          <input id="ontology-root" value={rootId} onChange={(event) => setRootId(event.target.value)} />
        </div>
        <div className="field">
          <label htmlFor="ontology-depth">遍历深度</label>
          <input
            id="ontology-depth"
            inputMode="numeric"
            value={depth}
            onChange={(event) => setDepth(event.target.value)}
          />
        </div>
        <div className="field checkbox">
          <label htmlFor="include-mappings">
            <input
              id="include-mappings"
              type="checkbox"
              checked={includeMappings}
              onChange={(event) => setIncludeMappings(event.target.checked)}
            />
            Mapping
          </label>
          <label htmlFor="include-constraints">
            <input
              id="include-constraints"
              type="checkbox"
              checked={includeConstraints}
              onChange={(event) => setIncludeConstraints(event.target.checked)}
            />
            Constraint
          </label>
          <label htmlFor="include-evidence">
            <input
              id="include-evidence"
              type="checkbox"
              checked={includeEvidence}
              onChange={(event) => setIncludeEvidence(event.target.checked)}
            />
            Evidence
          </label>
        </div>
        <button type="submit" disabled={!connected || !rootId}>
          解析邻接
        </button>
      </form>
      {resolveMessage && <p role="alert">{resolveMessage}</p>}

      {resolve.status === 'idle' && <p>从推荐入口或搜索结果中选择一个术语解析邻接图与详情。</p>}
      {resolve.status === 'loading' && <p role="status">正在解析邻接图…</p>}
      {resolve.status === 'failed' && (
        <p role="alert">
          {resolve.message}{' '}
          <button
            type="button"
            className="secondary"
            onClick={() => {
              const session = sessionRef.current;
              if (session && rootId) void loadResolve(session, rootId);
            }}
          >
            重试
          </button>
        </p>
      )}
      {resolve.status === 'ready' && resolve.data && (
        <div>
          <SliceView version={resolve.data.version} slice={resolve.data.slice} />
          <p className="status">
            服务端返回 {resolve.data.terms.length} 个术语、{resolve.data.relations.length} 条关系、
            {resolve.data.mappings.length} 条 Mapping、{resolve.data.constraints.length} 条 Constraint、
            {resolve.data.evidence.length} 条 Evidence。
          </p>
          <OntologyGraph
            nodes={nodes}
            relations={resolve.data.relations}
            selectedId={nodeId}
            onSelect={setNodeId}
          />
          <OntologyDetails
            nodeId={nodeId}
            terms={resolve.data.terms}
            relations={resolve.data.relations}
            mappings={resolve.data.mappings}
            constraints={resolve.data.constraints}
            evidence={resolve.data.evidence}
          />
        </div>
      )}
    </section>
  );
}
