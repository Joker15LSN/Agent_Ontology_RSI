/**
 * 本体读取与同源后端之间的唯一接口层（迭代 3）。
 *
 * 身份与权限
 * - 三个入口都带 `Authorization: Bearer <Demo 凭据>`；凭据由调用方传入，只存在于当前页面会话，
 *   本模块不写持久化存储、URL 或静态资源。
 * - 请求体与查询串只带契约里的查询参数，不带任何可改变身份或租户的字段；可见范围由服务端裁剪。
 * - 401 → `unauthenticated`，403 → `forbidden`，404 → `not_found`，422 → `invalid_filter`。
 *
 * 时态
 * - `as_of`（业务生效时间）与 `known_at`（系统记录时间）各自独立传入，缺省时由服务端取默认切片。
 * - 三个入口共用同一份 `version` / `slice` 解码，页面按返回的切片展示，不自行推算。
 *
 * 失败行为
 * - 载荷违反契约按 `invalid` 处理，不静默补齐；`description`／`score`／`track`／`source_uri`
 *   之外的共同字段缺失即拒绝。
 * - `Detail` 在共同字段之外保留服务端扩展字段于 `attributes`，扩展不破坏共同字段。
 */

import { describeError, isRecord, readErrorDetail, type JsonRecord } from './http';

export type OntologyTrack = 'authoritative' | 'adaptive';

export type TemporalSlice = { as_of: string; known_at: string };

export type VersionedSlice = { version: string; slice: TemporalSlice };

export type TermSummary = {
  id: string;
  name: string;
  domain: string;
  kind: string;
  description: string | null;
  aliases: string[];
  track: OntologyTrack;
  score: number | null;
};

export type Relation = {
  id: string;
  source_id: string;
  target_id: string;
  type: string;
  label: string;
  track: OntologyTrack;
};

export type Detail = {
  id: string;
  target_ids: string[];
  title: string;
  description: string;
  track: OntologyTrack | null;
  source_uri: string | null;
  attributes: JsonRecord;
};

export type CatalogEntry = { id: string; label: string };

export type OntologyManifest = VersionedSlice & {
  domains: CatalogEntry[];
  kinds: CatalogEntry[];
  featured: TermSummary[];
};

export type BrowseResult = VersionedSlice & { results: TermSummary[] };

export type ResolveResult = VersionedSlice & {
  terms: TermSummary[];
  relations: Relation[];
  mappings: Detail[];
  constraints: Detail[];
  evidence: Detail[];
};

export type TemporalSelection = { asOf?: string; knownAt?: string };

export type BrowseQuery = TemporalSelection & {
  q: string;
  limit?: number;
  domain?: string;
  kind?: string;
};

export type ResolveQuery = TemporalSelection & {
  conceptIds: string[];
  depth?: number;
  includeMappings?: boolean;
  includeConstraints?: boolean;
  includeEvidence?: boolean;
};

export type OntologyFailureKind =
  | 'unauthenticated'
  | 'forbidden'
  | 'not_found'
  | 'invalid_filter'
  | 'invalid'
  | 'unavailable';

export class OntologyError extends Error {
  readonly kind: OntologyFailureKind;

  constructor(kind: OntologyFailureKind, message: string) {
    super(message);
    this.name = 'OntologyError';
    this.kind = kind;
  }
}

export type OntologySession = {
  readManifest(temporal?: TemporalSelection, signal?: AbortSignal): Promise<OntologyManifest>;
  browse(query: BrowseQuery, signal?: AbortSignal): Promise<BrowseResult>;
  resolve(query: ResolveQuery, signal?: AbortSignal): Promise<ResolveResult>;
};

const TRACKS: OntologyTrack[] = ['authoritative', 'adaptive'];
const DETAIL_COMMON_KEYS = new Set([
  'id',
  'target_ids',
  'title',
  'description',
  'track',
  'source_uri',
]);

function invalid(message: string): OntologyError {
  return new OntologyError('invalid', message);
}

function asRecord(value: unknown, context: string): JsonRecord {
  if (!isRecord(value)) throw invalid(`${context} 不是 JSON 对象`);
  return value;
}

function readString(source: JsonRecord, key: string, context: string): string {
  const value = source[key];
  if (typeof value !== 'string') throw invalid(`${context}.${key} 缺失或不是字符串`);
  return value;
}

function readOptionalString(source: JsonRecord, key: string, context: string): string | null {
  const value = source[key];
  if (value === null || value === undefined) return null;
  if (typeof value !== 'string') throw invalid(`${context}.${key} 不是字符串或 null`);
  return value;
}

function readStringArray(source: JsonRecord, key: string, context: string): string[] {
  const value = source[key];
  if (!Array.isArray(value)) throw invalid(`${context}.${key} 不是数组`);
  return value.map((item, index) => {
    if (typeof item !== 'string') throw invalid(`${context}.${key}[${index}] 不是字符串`);
    return item;
  });
}

function readOptionalNumber(source: JsonRecord, key: string, context: string): number | null {
  const value = source[key];
  if (value === null || value === undefined) return null;
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    throw invalid(`${context}.${key} 不是数值或 null`);
  }
  return value;
}

function readTrack(source: JsonRecord, key: string, context: string): OntologyTrack {
  const value = readString(source, key, context);
  if (!TRACKS.includes(value as OntologyTrack)) throw invalid(`${context}.${key} 取值无效：${value}`);
  return value as OntologyTrack;
}

function readOptionalTrack(source: JsonRecord, key: string, context: string): OntologyTrack | null {
  const value = source[key];
  if (value === null || value === undefined) return null;
  return readTrack(source, key, context);
}

function parseVersionedSlice(source: JsonRecord, context: string): VersionedSlice {
  const slice = asRecord(source.slice, `${context}.slice`);
  return {
    version: readString(source, 'version', context),
    slice: {
      as_of: readString(slice, 'as_of', `${context}.slice`),
      known_at: readString(slice, 'known_at', `${context}.slice`),
    },
  };
}

function parseTerm(value: unknown, context: string): TermSummary {
  const source = asRecord(value, context);
  return {
    id: readString(source, 'id', context),
    name: readString(source, 'name', context),
    domain: readString(source, 'domain', context),
    kind: readString(source, 'kind', context),
    description: readOptionalString(source, 'description', context),
    aliases: readStringArray(source, 'aliases', context),
    track: readTrack(source, 'track', context),
    score: readOptionalNumber(source, 'score', context),
  };
}

function parseRelation(value: unknown, context: string): Relation {
  const source = asRecord(value, context);
  return {
    id: readString(source, 'id', context),
    source_id: readString(source, 'source_id', context),
    target_id: readString(source, 'target_id', context),
    type: readString(source, 'type', context),
    label: readString(source, 'label', context),
    track: readTrack(source, 'track', context),
  };
}

function parseDetail(value: unknown, context: string): Detail {
  const source = asRecord(value, context);
  const attributes: JsonRecord = {};
  for (const [key, item] of Object.entries(source)) {
    if (!DETAIL_COMMON_KEYS.has(key)) attributes[key] = item;
  }
  return {
    id: readString(source, 'id', context),
    target_ids: readStringArray(source, 'target_ids', context),
    title: readString(source, 'title', context),
    description: readString(source, 'description', context),
    track: readOptionalTrack(source, 'track', context),
    source_uri: readOptionalString(source, 'source_uri', context),
    attributes,
  };
}

function parseCatalog(value: unknown, context: string): CatalogEntry {
  const source = asRecord(value, context);
  return { id: readString(source, 'id', context), label: readString(source, 'label', context) };
}

function parseArray<T>(
  source: JsonRecord,
  key: string,
  context: string,
  parse: (value: unknown, context: string) => T,
): T[] {
  const value = source[key];
  if (!Array.isArray(value)) throw invalid(`${context}.${key} 不是数组`);
  return value.map((item, index) => parse(item, `${context}.${key}[${index}]`));
}

function parseManifest(value: unknown): OntologyManifest {
  const context = 'OntologyManifest';
  const source = asRecord(value, context);
  return {
    ...parseVersionedSlice(source, context),
    domains: parseArray(source, 'domains', context, parseCatalog),
    kinds: parseArray(source, 'kinds', context, parseCatalog),
    featured: parseArray(source, 'featured', context, parseTerm),
  };
}

function parseBrowse(value: unknown): BrowseResult {
  const context = 'BrowseResult';
  const source = asRecord(value, context);
  return {
    ...parseVersionedSlice(source, context),
    results: parseArray(source, 'results', context, parseTerm),
  };
}

function parseResolve(value: unknown): ResolveResult {
  const context = 'ResolveResult';
  const source = asRecord(value, context);
  return {
    ...parseVersionedSlice(source, context),
    terms: parseArray(source, 'terms', context, parseTerm),
    relations: parseArray(source, 'relations', context, parseRelation),
    mappings: parseArray(source, 'mappings', context, parseDetail),
    constraints: parseArray(source, 'constraints', context, parseDetail),
    evidence: parseArray(source, 'evidence', context, parseDetail),
  };
}

function parseJson(text: string, context: string): unknown {
  try {
    return JSON.parse(text);
  } catch {
    throw invalid(`${context} 不是合法 JSON`);
  }
}

async function failureFrom(response: Response): Promise<OntologyError> {
  const detail = await readErrorDetail(response);
  const suffix = detail ? `（${detail}）` : '';
  if (response.status === 401) {
    return new OntologyError('unauthenticated', `本体接口拒绝访问：凭据缺失或无效${suffix}`);
  }
  if (response.status === 403) {
    return new OntologyError('forbidden', `当前身份没有该操作权限${suffix}`);
  }
  if (response.status === 404) {
    return new OntologyError('not_found', `目标不存在或不可读${suffix}`);
  }
  if (response.status === 422) {
    return new OntologyError('invalid_filter', `过滤参数无效${suffix}`);
  }
  return new OntologyError('unavailable', `请求失败（HTTP ${response.status}）${suffix}`);
}

function applyTemporal(target: URLSearchParams, temporal?: TemporalSelection): void {
  const asOf = temporal?.asOf?.trim();
  const knownAt = temporal?.knownAt?.trim();
  if (asOf) target.set('as_of', asOf);
  if (knownAt) target.set('known_at', knownAt);
}

/**
 * 凭据为空时表示匿名访问：不带 `Authorization`，由服务端返回 401。
 */
export function openOntologySession(credential: string): OntologySession {
  const token = credential.trim();
  const authorization: Record<string, string> = token ? { Authorization: `Bearer ${token}` } : {};

  async function send(
    path: string,
    init: { method?: string; body?: string } = {},
    signal?: AbortSignal,
  ): Promise<Response> {
    const headers: Record<string, string> = { Accept: 'application/json', ...authorization };
    if (init.body !== undefined) headers['Content-Type'] = 'application/json';
    try {
      return await fetch(path, {
        method: init.method ?? 'GET',
        headers,
        body: init.body,
        signal,
      });
    } catch (cause) {
      if (signal?.aborted) throw cause;
      throw new OntologyError('unavailable', `无法连接本体接口：${describeError(cause)}`);
    }
  }

  async function readJson(
    path: string,
    init: { method?: string; body?: string } = {},
    signal?: AbortSignal,
  ): Promise<unknown> {
    const response = await send(path, init, signal);
    if (!response.ok) throw await failureFrom(response);
    return parseJson(await response.text(), '本体响应');
  }

  return {
    async readManifest(temporal, signal) {
      const params = new URLSearchParams();
      applyTemporal(params, temporal);
      const query = params.toString();
      return parseManifest(
        await readJson(`/api/ontology/manifest${query ? `?${query}` : ''}`, {}, signal),
      );
    },

    async browse(query, signal) {
      const params = new URLSearchParams();
      params.set('q', query.q);
      if (query.limit !== undefined) params.set('limit', String(query.limit));
      if (query.domain) params.set('domain', query.domain);
      if (query.kind) params.set('kind', query.kind);
      applyTemporal(params, query);
      return parseBrowse(await readJson(`/api/ontology/browse?${params.toString()}`, {}, signal));
    },

    async resolve(query, signal) {
      const body: JsonRecord = { concept_ids: query.conceptIds };
      if (query.depth !== undefined) body.depth = query.depth;
      if (query.includeMappings !== undefined) body.include_mappings = query.includeMappings;
      if (query.includeConstraints !== undefined) body.include_constraints = query.includeConstraints;
      if (query.includeEvidence !== undefined) body.include_evidence = query.includeEvidence;
      const asOf = query.asOf?.trim();
      const knownAt = query.knownAt?.trim();
      if (asOf) body.as_of = asOf;
      if (knownAt) body.known_at = knownAt;
      return parseResolve(
        await readJson(
          '/api/ontology/resolve',
          { method: 'POST', body: JSON.stringify(body) },
          signal,
        ),
      );
    },
  };
}
