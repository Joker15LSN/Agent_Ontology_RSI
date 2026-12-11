#!/usr/bin/env node
/**
 * D07 前端临时样例服务。
 *
 * 真实 D07 后端尚未集成进本工作树，本服务只按共享任务单里的接口约定提供 `/api/counterfactual/*`，
 * 供前端在浏览器里复验预置故障授权、触发、轮询、报告六段与门控展示；它不是交付运行面的一部分，
 * 正式验收以真实集成候选为准。数据全部是合成样例：不含真实盲测题干、标签或答案，盲测只给聚合值。
 * 其余 `/api/*` 原样转发到本机 Compose 工作台，其余路径提供 `web/dist` 静态资源，因此同源约束与真实部署一致。
 *
 * 样例凭据（仅本服务识别，不是 Demo 正式凭据）：
 * - `sample-operator`：可读全部预置故障与报告，并可触发。
 * - `sample-viewer`：只读，`can_run` 为 false，写请求 403。
 * - `sample-outsider`：对整个入口 403。
 * 无凭据或未知凭据一律 401。
 *
 * 状态码：401 身份缺失/无效、403 权限不足或幂等键属于另一身份、404 未知或不可见、
 * 409 幂等键换体、422 输入无效（缺 Idempotency-Key、非法 JSON、多余字段、未知 case_id）。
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

const DIAGNOSIS_LAYERS = [
  { layer: 1, question: '企业权威知识是否存在？', verdict: 'yes', attribution: null },
  { layer: 2, question: 'Ontology 是否正确表达？', verdict: 'no', attribution: 'ontology_gap' },
  { layer: 3, question: 'Retriever 是否完整召回？', verdict: 'yes', attribution: null },
  { layer: 4, question: '召回知识是否有效进入上下文？', verdict: 'yes', attribution: null },
  { layer: 5, question: 'Planner/Team/Agent 是否遵守业务规则？', verdict: 'yes', attribution: null },
  { layer: 6, question: '工具调用与数据源结果是否准确？', verdict: 'yes', attribution: null },
  { layer: 7, question: '是否触及基座模型推理上限？', verdict: 'no', attribution: null },
];

const MATRIX_BASE = {
  model: 'M_demo',
  snapshot: 'D_20261208',
  dataset: 'ds-iter2-v2',
  seeds: [11, 12, 13],
  sample_size: 180,
};

function completedReport(run) {
  return {
    id: run.id,
    case_id: run.case_id,
    status: 'completed',
    diagnosis: {
      layers: DIAGNOSIS_LAYERS,
      root_causes: ['ontology_gap'],
    },
    interventions: [
      {
        operator: 'Oracle Ontology',
        stage: 'MCP Server Mock 路由 / PG 候选快照',
        result: 'restored',
        evidence: ['ev:oracle-ontology:sample-1'],
      },
      {
        operator: 'Oracle Retrieval',
        stage: 'MiddlewareBase.on_acting（拦截 browse/resolve）',
        result: 'unchanged',
        evidence: [],
      },
      {
        operator: 'Oracle Verification',
        stage: 'MiddlewareBase.on_reply（替换 Verifier）',
        result: 'restored',
        evidence: ['ev:oracle-verification:sample-2'],
      },
    ],
    matrix: [
      { cell: 'A', label: '基线 (O0, H0)', ...MATRIX_BASE, ontology: 'O_demo', harness: 'H_iter6', pass_rate: 0.62 },
      { cell: 'B', label: '仅本体 (O1, H0)', ...MATRIX_BASE, ontology: 'O_demo_c1', harness: 'H_iter6', pass_rate: 0.684 },
      { cell: 'C', label: '仅 Harness (O0, H1)', ...MATRIX_BASE, ontology: 'O_demo', harness: 'H_iter6_c1', pass_rate: 0.651 },
      { cell: 'D', label: '联合 (O1, H1)', ...MATRIX_BASE, ontology: 'O_demo_c1', harness: 'H_iter6_c1', pass_rate: 0.727 },
    ],
    effects: { ontology_pp: 6.4, harness_pp: 3.1, interaction_pp: 1.2, total_pp: 10.7 },
    confidence_intervals: {
      ontology_pp: { low_pp: 2.1, high_pp: 10.8 },
      harness_pp: { low_pp: -0.4, high_pp: 6.6 },
      interaction_pp: { low_pp: -1.9, high_pp: 4.3 },
      total_pp: { low_pp: 5.2, high_pp: 16.1 },
    },
    blind_holdout: { delta_pp: 0.3, sample_size: 154 },
    gate: {
      conclusion: 'ACCEPT_PENDING_APPROVAL',
      reasons: ['ALL_GATES_PASSED', 'L3 本体变更需权威负责人签批'],
      requires_human_approval: true,
    },
  };
}

function blockedReport(run) {
  return {
    id: run.id,
    case_id: run.case_id,
    status: 'blocked',
    blocked_reason: '缺失配对样本：仅 37/180 题完成配对，且 B/C 两格锚点与 A 不一致。',
    diagnosis: { layers: DIAGNOSIS_LAYERS, root_causes: ['ontology_gap'] },
    interventions: [
      {
        operator: 'Oracle Ontology',
        stage: 'MCP Server Mock 路由 / PG 候选快照',
        result: 'restored',
        evidence: ['ev:oracle-ontology:sample-3'],
      },
    ],
    matrix: [
      { cell: 'A', label: '基线 (O0, H0)', ...MATRIX_BASE, ontology: 'O_demo', harness: 'H_iter6', pass_rate: 0.62 },
      {
        cell: 'B',
        label: '仅本体 (O1, H0)',
        ...MATRIX_BASE,
        ontology: 'O_demo_c1',
        harness: 'H_iter6',
        sample_size: 37,
        pass_rate: null,
      },
    ],
    effects: null,
    confidence_intervals: null,
    gate: null,
    gate_reason: '缺失配对样本或跨格锚点不一致，服务端拒绝出具门控报告。',
  };
}

function failedReport(run) {
  return {
    id: run.id,
    case_id: run.case_id,
    status: 'failed',
    error: 'Oracle 干预执行失败：离线回放环境不可用，本次运行未产出报告。',
    diagnosis: null,
    interventions: null,
    matrix: null,
    effects: null,
    confidence_intervals: null,
    gate: null,
  };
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
  return { id: run.id, case_id: run.case_id, status };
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
    if (typeof key !== 'string' || !key.trim()) return send(res, 422, { detail: '缺少 Idempotency-Key' });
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
