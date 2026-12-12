#!/usr/bin/env node
/**
 * D07 前端临时样例服务。
 *
 * 真实 D07 后端尚未集成进本工作树，本服务只按共享任务单与真实后端 `counterfactual/contracts.py`
 * 的响应契约提供 `/api/counterfactual/*`，供前端在浏览器里复验预置故障授权、触发、轮询、报告六段与门控展示；
 * 它不是交付运行面的一部分，正式验收以真实集成候选为准。数据全部是合成样例：不含真实盲测题干、标签或答案，
 * 盲测只给聚合值。其余 `/api/*` 原样转发到本机 Compose 工作台，其余路径提供 `web/dist` 静态资源，
 * 因此同源约束与真实部署一致。
 *
 * 响应与真实后端逐字段对齐：`matrix[]` 用 `model_version`／`snapshot_version`／`dataset_version`／`sample_count`，
 * `pass_rate` 为百分点（0..100）；`interventions[]` 用布尔 `recovered` + `result_note` + 对象数组 `evidence`；
 * 未完成、被阻断与失败一律返回空 `matrix`／空 `effects`／空 `confidence_intervals`／空 `interventions`，
 * 说明只放在 `notes` 与 `failures`，门控为 `gate.status = "not_run"`。
 *
 * 样例凭据（仅本服务识别，不是 Demo 正式凭据）：
 * - `sample-operator`：可读全部预置故障与报告，并可触发。
 * - `sample-viewer`：只读，`can_run` 为 false，写请求 403。
 * - `sample-outsider`：对整个入口 403。
 * 无凭据或未知凭据一律 401。
 *
 * 状态码：401 身份缺失/无效、403 权限不足或幂等键属于另一身份、404 未知或不可见、
 * 409 幂等键换体、422 输入无效（缺或过短的 Idempotency-Key、非法 JSON、多余字段、未知 case_id）。
 *
 * 运行：`node web/sample/d07-sample-service.mjs`（默认 SAMPLE_PORT=21274，SAMPLE_UPSTREAM=http://127.0.0.1:21273）。
 */

import { createServer, request as httpRequest } from 'node:http';
import { readFile } from 'node:fs/promises';
import { extname, join, normalize, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';

const PORT = Number(process.env.SAMPLE_PORT ?? 21274);
const UPSTREAM = process.env.SAMPLE_UPSTREAM ?? 'http://127.0.0.1:21273';
const DIST = resolve(process.env.SAMPLE_DIST ?? fileURLToPath(new URL('../dist', import.meta.url)));
const IDEMPOTENCY_MIN = 4;

const TOKENS = new Map([
  ['sample-operator', { subject: 'demo-attribution-operator', canRun: true, canRead: true }],
  ['sample-viewer', { subject: 'demo-attribution-viewer', canRun: false, canRead: true }],
  ['sample-outsider', { subject: 'demo-attribution-outsider', canRun: false, canRead: false }],
]);

const CASES = [
  {
    id: 'case-ontology-gap',
    title: '区域-组织映射缺口（本体缺陷）',
    domains: ['contract_ops', 'hr_org'],
  },
  {
    id: 'case-retrieval-miss',
    title: '关键规则召回缺失（检索缺陷）',
    domains: ['contract_ops'],
  },
  {
    id: 'case-coupled-ontology-harness',
    title: '口径变更与核验缺失耦合（双层耦合）',
    domains: ['contract_ops', 'hr_org'],
  },
  {
    id: 'case-missing-pairs',
    title: '配对样本不足（缺样本阻断演示）',
    domains: ['hr_org'],
  },
];

const SEEDS = [11, 12, 13];
const QUESTION_IDS = Array.from({ length: 12 }, (_, index) => `case-ontology-gap-q${index + 1}`);
const SAMPLE_COUNT = QUESTION_IDS.length * SEEDS.length;
const ANCHOR_VALUES = {
  model_version: 'M_demo',
  snapshot_version: 'D_iter5',
  dataset_version: 'ds-iter2-v2',
  evaluation_version: 'ev-iter5',
};
const HARNESS_BUNDLES = { H0: 'rel-demo-h0', H1: 'rel-demo-h1' };

/** 一格反事实实验：轴取值 + 对齐要件 + 样本量与通过率；`pass_rate` 与效应同为百分点（0..100）。 */
function cellRow(cell, ontology, harness, passedSamples) {
  return {
    cell,
    ontology,
    harness,
    ...ANCHOR_VALUES,
    seeds: SEEDS,
    question_count: QUESTION_IDS.length,
    sample_count: SAMPLE_COUNT,
    pass_rate: Number(((passedSamples / SAMPLE_COUNT) * 100).toFixed(4)),
    passed_samples: passedSamples,
    components: {},
    release_bundle_id: HARNESS_BUNDLES[harness],
  };
}

const MATRIX = [
  cellRow('A', 'O0', 'H0', 0),
  cellRow('B', 'O1', 'H0', 6),
  cellRow('C', 'O0', 'H1', 24),
  cellRow('D', 'O1', 'H1', 36),
];

const EFFECTS = { ontology_pp: 16.6667, harness_pp: 66.6667, interaction_pp: 16.6666, total_pp: 100 };
const INTERVALS = {
  ontology_pp: { low_pp: 4.2, high_pp: 29.1 },
  harness_pp: { low_pp: 48, high_pp: 85.4 },
  interaction_pp: { low_pp: -1.9, high_pp: 35.2 },
  total_pp: { low_pp: 80.5, high_pp: 100 },
};
const CI_METHOD = Object.fromEntries(
  Object.keys(INTERVALS).map((key) => [
    key,
    { unit: 'percentage_points', method: 'paired_percentile_bootstrap', resamples: 2000, seeds: SEEDS },
  ]),
);

const ALIGNED = {
  questions: QUESTION_IDS,
  seeds: SEEDS,
  cells: ['A', 'B', 'C', 'D'],
  ...ANCHOR_VALUES,
  harness_versions: { A: 'H0', B: 'H0', C: 'H1', D: 'H1' },
  ontology_axes: { A: 'O0', B: 'O1', C: 'O0', D: 'O1' },
  question_count: QUESTION_IDS.length,
  sample_count: SAMPLE_COUNT,
};

const DIAGNOSIS = {
  primary_layer: 'R2',
  confidence: 'confirmed',
  layers: [
    {
      layer: 'R2',
      label: 'Ontology 缺陷',
      question: 'Ontology 是否正确表达（Term/Mapping/Relation/Constraint）？',
      route: 'Ontology Evolver（含 L2/L3 治理审批）',
      weight: 0.6667,
      samples: ['A:case-ontology-gap-q1:11', 'A:case-ontology-gap-q2:12'],
    },
    {
      layer: 'R3',
      label: 'Harness Retrieval 缺陷',
      question: 'Retriever 是否完整召回目标实体与关键子图？',
      route: 'Harness Evolver（检索与 Tool 描述）',
      weight: 0.3333,
      samples: ['A:case-ontology-gap-q2:13'],
    },
  ],
  samples: SAMPLE_COUNT,
  confirmed: 24,
  attribution_accuracy: 0.9167,
  first_deviations: [
    {
      question_id: 'case-ontology-gap-q1',
      seed: 11,
      cell: 'A',
      layer: 'R2',
      trace_id: 'a1b2c3d4e5f60718293a4b5c6d7e8f90',
      event_index: 2,
      layers: ['R2'],
      declared: 'R2',
      agrees: true,
    },
  ],
  start_version: { ...ANCHOR_VALUES },
  notes: [
    `七层归因基于 ${SAMPLE_COUNT} 条已判分样本的实况轨迹（多标签，首偏离按因果顺序取最早一层）`,
    '单点归因准确率 91.67%（仅在有独立可判分标签的 24 条样本上统计），达到验收下限 85%',
  ],
};

const INTERVENTIONS = [
  {
    id: 'oi-ontology',
    operator: 'Oracle Ontology',
    // 真实后端允许 stage 为空：此时由接缝 `seam` 说明干预落在哪一段。
    stage: '',
    seam: 'MCP Server Mock 路由 / PG 候选快照',
    cell: 'A',
    injected: { ontology_view: 'O_demo_c1' },
    recovered: true,
    recovery_seeds: [11, 12],
    recovered_samples: ['A:case-ontology-gap-q1:11', 'A:case-ontology-gap-q1:12'],
    sufficient_improvement: true,
    sole_cause: false,
    layer: 'R2',
    evidence: [
      {
        trace_id: '3f2a1c4d5e6f708192a3b4c5d6e7f809',
        question_id: 'case-ontology-gap-q1',
        seed: 11,
        terminal: 'verified',
      },
      {
        trace_id: '7b1c2d3e4f5061728394a5b6c7d8e9f0',
        question_id: 'case-ontology-gap-q1',
        seed: 12,
        terminal: 'verified',
      },
      // 该角色的轨迹引用被服务端裁剪为 null：前端不得回填或伪造。
      { trace_id: null, question_id: 'case-ontology-gap-q2', seed: 13, terminal: 'failed' },
    ],
    result_note: '2/3 条配对样本在注入后立即恢复判分；仍失败 case-ontology-gap-q2',
  },
  {
    id: 'oi-retrieval',
    operator: 'Oracle Retrieval',
    stage: 'MiddlewareBase.on_acting（拦截 browse/resolve）',
    seam: 'MiddlewareBase.on_acting（拦截 browse/resolve）',
    cell: 'A',
    injected: { subgraph: 'standard' },
    recovered: false,
    recovery_seeds: [],
    recovered_samples: [],
    sufficient_improvement: false,
    sole_cause: false,
    layer: 'R3',
    evidence: [],
    result_note: '注入后没有配对样本恢复判分',
  },
  {
    id: 'oi-verification',
    operator: 'Oracle Verification',
    stage: 'MiddlewareBase.on_reply（替换 Verifier）',
    seam: 'MiddlewareBase.on_reply（替换 Verifier）',
    cell: 'C',
    injected: { verifier: 'standard' },
    recovered: true,
    recovery_seeds: [11, 12, 13],
    recovered_samples: ['C:case-ontology-gap-q3:11'],
    sufficient_improvement: true,
    sole_cause: false,
    layer: 'R5',
    evidence: [
      {
        trace_id: '9d8c7b6a5f4e3d2c1b0a9f8e7d6c5b4a',
        question_id: 'case-ontology-gap-q3',
        seed: 11,
        terminal: 'verified',
      },
    ],
    result_note: '3/3 条配对样本在注入后立即恢复判分',
  },
];

const GATE_PASS = {
  status: 'pass',
  joint_release_allowed: true,
  reasons: ['分解恒等式残差 0，四格统计自洽', '交互项 16.6666 pp 未触及阻断阈值 -2 pp'],
  thresholds_version: 'gate-v1',
  conflict_block_pp: -2,
  measured: {
    ...EFFECTS,
    identity_residual: 0,
    identity_verified: true,
    mcnemar_p_value: 0.0012,
    attribution_accuracy: 0.9167,
    ci_unit: 'percentage_points',
  },
  bound_to: {
    contract_version: 'cf-joint-v1',
    baseline: { harness: 'H0', release_bundle_id: HARNESS_BUNDLES.H0 },
    snapshot: { snapshot_version: ANCHOR_VALUES.snapshot_version },
    reports: { A: 'digest-a', B: 'digest-b', C: 'digest-c', D: 'digest-d' },
    eval_batch_id: 'cf-case-ontology-gap-11',
  },
};

const GATE_NOT_RUN = {
  status: 'not_run',
  joint_release_allowed: null,
  reasons: [],
  thresholds_version: '',
  conflict_block_pp: -2,
  measured: {},
  bound_to: {},
};

function completedReport(run) {
  return {
    id: run.id,
    case_id: run.case_id,
    status: 'completed',
    preset_kind: 'ontology',
    domains: ['contract_ops', 'hr_org'],
    aligned: ALIGNED,
    matrix: MATRIX,
    effects: EFFECTS,
    identity: { ...EFFECTS, residual_pp: 0, verified: true },
    confidence_intervals: INTERVALS,
    ci_method: CI_METHOD,
    mcnemar: { p_value: 0.0012, method: 'mcnemar_exact_binomial' },
    diagnosis: DIAGNOSIS,
    interventions: INTERVENTIONS,
    gate: GATE_PASS,
    parent_metrics: {},
    failures: [],
    notes: [
      `四格真跑 ${SAMPLE_COUNT * 4} 条配对样本（${QUESTION_IDS.length} 题 × ${SEEDS.length} 种子 × 4 格）`,
      '判定读未覆盖账本重算的权威读数；证据批 cf-case-ontology-gap-11',
    ],
  };
}

/** 无结果时的空值投影：矩阵与统计一律留空，只给状态、原因与失败清单。 */
function emptyReport(run, status, notes, failures = []) {
  return {
    id: run.id,
    case_id: run.case_id,
    status,
    preset_kind: 'ontology',
    domains: ['contract_ops', 'hr_org'],
    matrix: [],
    effects: {},
    confidence_intervals: {},
    interventions: [],
    gate: GATE_NOT_RUN,
    parent_metrics: {},
    failures,
    notes,
  };
}

function blockedReport(run) {
  return emptyReport(
    run,
    'blocked',
    [
      '四格证据未对齐，本轮拒绝出具矩阵：InvalidMatrix',
      '本轮无评测结果：缺失配对样本：仅 37/180 题完成配对，且 B/C 两格锚点与 A 不一致。',
    ],
    [
      {
        id: 'InvalidMatrix',
        detail: '缺失配对样本：仅 37/180 题完成配对，且 B/C 两格锚点与 A 不一致。',
      },
    ],
  );
}

function failedReport(run) {
  return emptyReport(
    run,
    'failed',
    ['本轮无评测结果：RuntimeError: 离线回放环境不可用，本次运行未产出报告。'],
    [{ id: 'RuntimeError', detail: '离线回放环境不可用，本次运行未产出报告。' }],
  );
}

function pendingReport(run, status) {
  return emptyReport(run, status, ['本轮无评测结果：运行尚未完成']);
}

const RUNS = new Map([
  ['run-sample-completed', { id: 'run-sample-completed', case_id: 'case-ontology-gap', kind: 'completed', createdAt: 0 }],
  ['run-sample-blocked', { id: 'run-sample-blocked', case_id: 'case-missing-pairs', kind: 'blocked', createdAt: 0 }],
  ['run-sample-failed', { id: 'run-sample-failed', case_id: 'case-retrieval-miss', kind: 'failed', createdAt: 0 }],
]);

const IDEMPOTENCY = new Map();
let sequence = 0;
const QUEUED_MS = 2000;
const RUNNING_MS = 5000;

const CONTENT_TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.json': 'application/json; charset=utf-8',
  '.png': 'image/png',
  '.ico': 'image/x-icon',
};

function send(res, status, payload) {
  const body = JSON.stringify(payload);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(body),
    'Cache-Control': 'no-store',
  });
  res.end(body);
}

function identityOf(req) {
  const header = req.headers.authorization;
  if (typeof header !== 'string' || !header.startsWith('Bearer ')) return null;
  return TOKENS.get(header.slice('Bearer '.length).trim()) ?? null;
}

function statusOf(run) {
  if (run.kind !== 'pending') return run.kind;
  const elapsed = Date.now() - run.createdAt;
  if (elapsed < QUEUED_MS) return 'queued';
  if (elapsed < RUNNING_MS) return 'running';
  return 'completed';
}

function summaryOf(run) {
  return { id: run.id, case_id: run.case_id, status: statusOf(run) };
}

function detailOf(run) {
  const status = statusOf(run);
  if (status === 'completed') return completedReport(run);
  if (status === 'blocked') return blockedReport(run);
  if (status === 'failed') return failedReport(run);
  return pendingReport(run, status);
}

async function readBody(req) {
  const chunks = [];
  for await (const chunk of req) chunks.push(chunk);
  const text = Buffer.concat(chunks).toString('utf8');
  if (!text) return {};
  try {
    return JSON.parse(text);
  } catch {
    return null;
  }
}

function proxy(req, res) {
  const target = new URL(req.url, UPSTREAM);
  const headers = { ...req.headers, host: target.host };
  const upstream = httpRequest(
    {
      hostname: target.hostname,
      port: target.port,
      path: target.pathname + target.search,
      method: req.method,
      headers,
    },
    (upstreamRes) => {
      res.writeHead(upstreamRes.statusCode ?? 502, upstreamRes.headers);
      upstreamRes.pipe(res);
    },
  );
  upstream.on('error', (cause) => {
    send(res, 502, { detail: `样例服务无法连接真实后端：${cause.message}` });
  });
  req.pipe(upstream);
}

async function serveStatic(req, res) {
  const url = new URL(req.url, 'http://sample.local');
  const relative = normalize(decodeURIComponent(url.pathname)).replace(/^([/\\])+/, '');
  const candidate = join(DIST, relative);
  const target = relative && candidate.startsWith(DIST + sep) ? candidate : join(DIST, 'index.html');
  try {
    const body = await readFile(target);
    res.writeHead(200, {
      'Content-Type': CONTENT_TYPES[extname(target)] ?? 'application/octet-stream',
      'Content-Length': body.length,
    });
    res.end(body);
  } catch {
    try {
      const fallback = await readFile(join(DIST, 'index.html'));
      res.writeHead(200, { 'Content-Type': CONTENT_TYPES['.html'], 'Content-Length': fallback.length });
      res.end(fallback);
    } catch {
      res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('web/dist 不存在，请先构建前端。');
    }
  }
}

async function handleApi(req, res, url) {
  const identity = identityOf(req);
  const path = url.pathname;

  if (path === '/api/counterfactual/cases' && req.method === 'GET') {
    if (!identity) return send(res, 401, { detail: '凭据缺失或无效' });
    if (!identity.canRead) return send(res, 403, { detail: '当前身份没有归因与反事实入口' });
    return send(res, 200, {
      cases: CASES.map((item) => ({ ...item, can_run: identity.canRun })),
    });
  }

  if (path === '/api/counterfactual/runs' && req.method === 'GET') {
    if (!identity) return send(res, 401, { detail: '凭据缺失或无效' });
    if (!identity.canRead) return send(res, 403, { detail: '当前身份没有归因与反事实入口' });
    return send(res, 200, { runs: [...RUNS.values()].map(summaryOf) });
  }

  if (path === '/api/counterfactual/runs' && req.method === 'POST') {
    if (!identity) return send(res, 401, { detail: '凭据缺失或无效' });
    if (!identity.canRead || !identity.canRun) return send(res, 403, { detail: '当前身份没有触发权限' });
    const key = req.headers['idempotency-key'];
    if (typeof key !== 'string' || key.trim().length < IDEMPOTENCY_MIN) {
      return send(res, 422, { detail: `触发预置故障评测必须携带 >= ${IDEMPOTENCY_MIN} 字符的 Idempotency-Key` });
    }
    const body = await readBody(req);
    if (body === null) return send(res, 422, { detail: '请求体不是合法 JSON' });
    const keys = Object.keys(body);
    if (keys.length !== 1 || keys[0] !== 'case_id') {
      return send(res, 422, { detail: '请求体只能包含 case_id' });
    }
    const caseId = body.case_id;
    if (typeof caseId !== 'string' || !CASES.some((item) => item.id === caseId)) {
      return send(res, 404, { detail: '预置故障不存在或当前身份不可见' });
    }
    const fingerprint = `${req.method} ${path} ${JSON.stringify(body)}`;
    const recorded = IDEMPOTENCY.get(key);
    if (recorded) {
      if (recorded.actor !== identity.subject) return send(res, 403, { detail: '幂等键属于另一签名身份' });
      if (recorded.fingerprint !== fingerprint) return send(res, 409, { detail: '幂等键已被另一操作占用' });
      return send(res, 200, summaryOf(RUNS.get(recorded.runId)));
    }
    sequence += 1;
    const run = { id: `run-sample-${sequence}`, case_id: caseId, kind: 'pending', createdAt: Date.now() };
    RUNS.set(run.id, run);
    IDEMPOTENCY.set(key, { fingerprint, actor: identity.subject, runId: run.id });
    return send(res, 200, summaryOf(run));
  }

  const runMatch = /^\/api\/counterfactual\/runs\/([^/]+)$/.exec(path);
  if (runMatch && req.method === 'GET') {
    if (!identity) return send(res, 401, { detail: '凭据缺失或无效' });
    if (!identity.canRead) return send(res, 403, { detail: '当前身份没有归因与反事实入口' });
    const run = RUNS.get(decodeURIComponent(runMatch[1]));
    if (!run) return send(res, 404, { detail: '运行不存在或当前身份不可见' });
    return send(res, 200, detailOf(run));
  }

  return proxy(req, res);
}

const server = createServer((req, res) => {
  const url = new URL(req.url ?? '/', 'http://sample.local');
  if (url.pathname.startsWith('/api/')) {
    handleApi(req, res, url).catch((cause) => {
      send(res, 500, { detail: `样例服务内部错误：${cause instanceof Error ? cause.message : String(cause)}` });
    });
    return;
  }
  serveStatic(req, res).catch(() => {
    res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('样例服务读取静态资源失败。');
  });
});

server.listen(PORT, '127.0.0.1', () => {
  process.stdout.write(`D07 样例服务已启动：http://127.0.0.1:${PORT}（上游 ${UPSTREAM}）\n`);
});
