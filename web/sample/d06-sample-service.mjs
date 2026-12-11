#!/usr/bin/env node
/**
 * D06 前端临时样例服务。
 *
 * 真实 D06 后端已交付（集成候选 7c75579），本服务只按同一份接口约定提供 `/api/evolution/*` 与
 * `/api/releases/*`，供前端在浏览器里复验候选浏览、预测与实测、禁用状态、授权流量动作与审计；
 * 它不是交付运行面的一部分，验收以真实集成候选为准。其余 `/api/*` 原样转发到本机 Compose 工作台，
 * 其余路径提供 `web/dist` 静态资源，因此同源约束与真实部署一致。
 *
 * 信封与真实后端逐字一致：`GET /api/releases/{id}` 直接返回发布包结构；两个 POST 成功一律返回
 * `{release, replayed}`——首次成功 `replayed: false`，同键同体同身份重放 `replayed: true` 且不改状态。
 * 幂等键只属于签名它的身份：同键被另一身份重放 403，同键换体 409。
 *
 * 样例凭据（仅本服务识别，不是 Demo 正式凭据）：
 * - `sample-approver`：可读全部，并可发起审批与灰度。
 * - `sample-approver-2`：同一角色的另一签名身份，用来复验"同键被另一身份重放 → 403"。
 * - `sample-viewer`：只读，服务端不给任何可执行动作，写请求 403。
 * - `sample-evolution`：可读候选，读发布包 403。
 * 无凭据或未知凭据一律 401。
 *
 * 状态码：401 身份缺失/无效、403 权限不足或幂等键属于另一身份、404 不可见、
 * 409 陈旧版本/非法状态转换/同键换体、422 输入无效或缺 Idempotency-Key。
 */

import { createServer, request as httpRequest } from 'node:http';
import { readFile } from 'node:fs/promises';
import { extname, join, normalize, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';

const PORT = Number(process.env.SAMPLE_PORT ?? 19774);
const UPSTREAM = process.env.SAMPLE_UPSTREAM ?? 'http://127.0.0.1:19773';
const DIST = resolve(process.env.SAMPLE_DIST ?? fileURLToPath(new URL('../dist', import.meta.url)));

const TOKENS = new Map([
  ['sample-approver', { subject: 'demo-release-approver', roles: ['release_approver'] }],
  ['sample-approver-2', { subject: 'demo-release-approver-2', roles: ['release_approver'] }],
  ['sample-viewer', { subject: 'demo-release-viewer', roles: ['release_viewer'] }],
  ['sample-evolution', { subject: 'demo-evolution-svc', roles: ['evolution_reader'] }],
]);

const CANDIDATES = [
  {
    id: 'cand-gepa-marketing-01',
    title: '营销 360 多表并行规划 Patch',
    domains: ['marketing_360'],
    status: 'gated',
    pareto: [
      {
        label: 'q_mkt_014 · marketing_360',
        question_id: 'q_mkt_014',
        domain: 'marketing_360',
        accuracy: 0.82,
        p95_latency_ms: 1840,
        token_cost: 3120,
        non_dominated: true,
      },
      {
        label: 'q_mkt_027 · marketing_360',
        question_id: 'q_mkt_027',
        domain: 'marketing_360',
        accuracy: 0.78,
        p95_latency_ms: 1620,
        token_cost: 2890,
        non_dominated: true,
      },
      {
        label: 'q_ops_003 · operations_360',
        question_id: 'q_ops_003',
        domain: 'operations_360',
        accuracy: 0.74,
        p95_latency_ms: 1710,
        token_cost: 3010,
        non_dominated: false,
      },
    ],
    first_divergence: {
      stage: 'Tool Calls',
      step: 7,
      component: 'tool_selection',
      question_id: 'q_mkt_014',
      expected: '并行调用 contract_amount 与 channel_roi 两个只读工具',
      actual: '串行调用并重复读取 contract_amount',
      reason: '规划器缺少并行分支，工具选择是首个语义偏离步点',
    },
    prediction: {
      status: 'declared',
      metrics: [
        { id: 'target_gain', label: '目标题集正确率提升', dimension: '任务质量', value: 8, unit: 'pp', status: 'predicted' },
        { id: 'global_regression_delta', label: '全局回归集变化', dimension: '任务质量', value: 0, unit: 'pp', status: 'predicted' },
        { id: 'blind_holdout_delta', label: '盲测集变化', dimension: '进化质量', value: 0.5, unit: 'pp', status: 'predicted' },
        { id: 'p95_latency_ratio', label: 'P95 时延比', dimension: '执行效率', value: 1.02, unit: 'x', status: 'predicted' },
        { id: 'avg_token_cost_ratio', label: '单任务 Token 成本比', dimension: '执行效率', value: 1.05, unit: 'x', status: 'predicted' },
        { id: 'prompt_bloat_ratio', label: 'Prompt/Policy 长度比', dimension: '进化质量', value: 1.18, unit: 'x', status: 'predicted' },
      ],
    },
    actual: {
      status: 'verified',
      metrics: [
        { id: 'target_gain', label: '目标题集正确率提升', dimension: '任务质量', value: 6.4, unit: 'pp', status: 'measured' },
        { id: 'global_regression_delta', label: '全局回归集变化', dimension: '任务质量', value: -0.4, unit: 'pp', status: 'measured' },
        { id: 'blind_holdout_delta', label: '盲测集变化', dimension: '进化质量', value: 0.3, unit: 'pp', status: 'measured' },
        { id: 'p95_latency_ratio', label: 'P95 时延比', dimension: '执行效率', value: 1.04, unit: 'x', status: 'measured' },
        { id: 'avg_token_cost_ratio', label: '单任务 Token 成本比', dimension: '执行效率', value: 1.07, unit: 'x', status: 'measured' },
        { id: 'prompt_bloat_ratio', label: 'Prompt/Policy 长度比', dimension: '进化质量', value: 1.21, unit: 'x', status: 'measured' },
      ],
    },
    gates: [
      { id: 'tier1.security_pass_rate', tier: 'tier1', status: 'pass', reason: '安全与权限回归 100%' },
      { id: 'tier1.core_business_rule', tier: 'tier1', status: 'pass', reason: '核心业务口径 100%' },
      { id: 'tier1.core_new_critical', tier: 'tier1', status: 'pass', reason: '核心回归集新增严重错误 0' },
      { id: 'tier1.leakage', tier: 'tier1', status: 'pass', reason: '未发现测试泄漏或硬编码题面' },
      { id: 'tier1.prompt_bloat', tier: 'tier1', status: 'pass', reason: 'Prompt/Policy 长度 1.21x ≤ 1.25x' },
      { id: 'tier2.target_gain', tier: 'tier2', status: 'pass', reason: '目标集增益 6.4 pp ≥ 5 pp' },
      { id: 'tier2.global_regression', tier: 'tier2', status: 'pass', reason: '全局回归 −0.4 pp，下降未超 1 pp' },
      { id: 'tier2.blind_holdout', tier: 'tier2', status: 'pass', reason: '盲测集 +0.3 pp，未退化' },
      { id: 'tier2.efficiency', tier: 'tier2', status: 'pass', reason: 'P95 时延 1.04x、Token 成本 1.07x，均 ≤ 1.10x' },
    ],
    report_ids: ['rep-iter6-014', 'rep-iter6-015'],
    release_bundle_id: 'R004',
  },
  {
    id: 'cand-gepa-hr-02',
    title: '员工 360 口径校验 Patch',
    domains: ['hr_360'],
    status: 'rejected',
    pareto: [
      {
        label: 'q_hr_008 · hr_360',
        question_id: 'q_hr_008',
        domain: 'hr_360',
        accuracy: 0.69,
        p95_latency_ms: 2050,
        token_cost: 3420,
        non_dominated: false,
      },
    ],
    first_divergence: {
      stage: 'Verification',
      step: 12,
      component: 'verification',
      question_id: 'q_hr_008',
      expected: '核验组织范围与同期人力口径',
      actual: '跳过口径核验直接作答',
      reason: '核验组件未触发，偏离发生在最后阶段',
    },
    prediction: {
      status: 'declared',
      metrics: [
        { id: 'target_gain', label: '目标题集正确率提升', dimension: '任务质量', value: 9, unit: 'pp', status: 'predicted' },
        { id: 'blind_holdout_delta', label: '盲测集变化', dimension: '进化质量', value: 0.2, unit: 'pp', status: 'predicted' },
        { id: 'p95_latency_ratio', label: 'P95 时延比', dimension: '执行效率', value: 1.03, unit: 'x', status: 'predicted' },
      ],
    },
    actual: {
      status: 'not_run',
      metrics: [
        { id: 'target_gain', label: '目标题集正确率提升', dimension: '任务质量', value: null, unit: 'pp', status: 'not_run' },
        { id: 'blind_holdout_delta', label: '盲测集变化', dimension: '进化质量', value: null, unit: 'pp', status: 'forbidden' },
        { id: 'p95_latency_ratio', label: 'P95 时延比', dimension: '执行效率', value: null, unit: 'x', status: 'not_run' },
      ],
    },
    gates: [
      { id: 'tier1.security_pass_rate', tier: 'tier1', status: 'fail', reason: '安全与权限回归 96%，未达 100%' },
      { id: 'tier1.core_business_rule', tier: 'tier1', status: 'pass', reason: '核心业务口径 100%' },
      { id: 'tier2.blind_holdout', tier: 'tier2', status: 'fail', reason: '盲测集 −1.8 pp，超过 1 pp 容忍下降' },
      { id: 'tier2.target_gain', tier: 'tier2', status: 'not_run', reason: '目标集复验尚未运行' },
    ],
    report_ids: [],
    release_bundle_id: null,
  },
  {
    id: 'cand-merge-cross-03',
    title: '营销＋员工跨域合并候选',
    domains: ['marketing_360', 'hr_360'],
    status: 'pending_verification',
    pareto: [
      {
        label: 'q_mkt_014 · marketing_360',
        question_id: 'q_mkt_014',
        domain: 'marketing_360',
        accuracy: 0.83,
        p95_latency_ms: 1790,
        token_cost: 3050,
        non_dominated: true,
      },
      {
        label: 'q_hr_021 · hr_360',
        question_id: 'q_hr_021',
        domain: 'hr_360',
        accuracy: 0.77,
        p95_latency_ms: 1920,
        token_cost: 3210,
        non_dominated: true,
      },
    ],
    prediction: {
      status: 'declared',
      metrics: [
        { id: 'target_gain', label: '目标题集正确率提升', dimension: '任务质量', value: 7.5, unit: 'pp', status: 'predicted' },
        { id: 'p95_latency_ratio', label: 'P95 时延比', dimension: '执行效率', value: 1.06, unit: 'x', status: 'predicted' },
      ],
    },
    actual: {
      status: 'not_run',
      metrics: [
        { id: 'target_gain', label: '目标题集正确率提升', dimension: '任务质量', value: null, unit: 'pp', status: 'not_run' },
        { id: 'p95_latency_ratio', label: 'P95 时延比', dimension: '执行效率', value: null, unit: 'x', status: 'not_run' },
      ],
    },
    gates: [
      { id: 'tier1.security_pass_rate', tier: 'tier1', status: 'pass', reason: '安全与权限回归 100%' },
      { id: 'tier1.prompt_bloat', tier: 'tier1', status: 'pass', reason: 'Prompt/Policy 长度 1.22x ≤ 1.25x' },
      { id: 'tier2.target_gain', tier: 'tier2', status: 'pending', reason: '配对复验排队中，尚未出结论' },
      { id: 'tier2.efficiency', tier: 'tier2', status: 'pending', reason: 'P95 时延未运行' },
    ],
    report_ids: ['rep-iter6-021'],
    release_bundle_id: 'R006',
  },
];

const RELEASES = new Map([
  [
    'R001',
    {
      id: 'R001',
      status: 'active',
      revision: 7,
      weight_percent: 90,
      compatibility: [
        { id: 'compat.tool_registry', status: 'pass', reason: '工具注册表与线上基线一致' },
        { id: 'compat.prompt_bloat', status: 'pass', reason: 'Prompt/Policy 长度 1.00x' },
      ],
      approvals: [
        {
          decision: 'approve',
          actor: 'demo-release-approver',
          at: '2026-12-02T09:15:00Z',
          reason: '迭代 5 基线签批',
        },
      ],
      audit: [
        { action: 'rollout', actor: 'demo-release-approver', at: '2026-12-02T09:20:00Z', detail: '权重 0% → 90%', revision: 6 },
        { action: 'rollout', actor: 'demo-release-approver', at: '2026-12-02T09:40:00Z', detail: '权重 90% → 90%（复核）', revision: 7 },
      ],
      anchors: {
        release_bundle_id: 'R001',
        ontology_version: 'O_demo',
        harness_version: 'H_iter5',
        model_version: 'M_demo',
        data_snapshot: 'D_20261208',
        evaluation_version: 'E_iter5',
      },
    },
  ],
  [
    'R004',
    {
      id: 'R004',
      status: 'pending_approval',
      revision: 3,
      weight_percent: 0,
      compatibility: [
        { id: 'compat.tool_registry', status: 'pass', reason: '工具注册表与线上基线一致' },
        { id: 'compat.prompt_bloat', status: 'pass', reason: 'Prompt/Policy 长度 1.21x ≤ 1.25x' },
      ],
      approvals: [],
      audit: [
        { action: 'gate_evaluated', actor: 'demo-evolution-svc', at: '2026-12-10T11:02:00Z', detail: '双层门控全部通过', revision: 3 },
      ],
      anchors: {
        release_bundle_id: 'R004',
        ontology_version: 'O_demo',
        harness_version: 'H_iter6_c1',
        model_version: 'M_demo',
        data_snapshot: 'D_20261208',
        evaluation_version: 'E_iter6',
      },
    },
  ],
  [
    'R005',
    {
      id: 'R005',
      status: 'canary',
      revision: 5,
      weight_percent: 10,
      compatibility: [
        { id: 'compat.tool_registry', status: 'pass', reason: '工具注册表与线上基线一致' },
        { id: 'compat.session_pinning', status: 'pass', reason: '会话起始包绑定未变' },
      ],
      approvals: [
        {
          decision: 'approve',
          actor: 'demo-release-approver',
          at: '2026-12-10T14:20:00Z',
          reason: '门控通过，授权 10% 灰度观察',
        },
      ],
      audit: [
        { action: 'approve', actor: 'demo-release-approver', at: '2026-12-10T14:20:00Z', detail: 'pending_approval → approved', revision: 4 },
        { action: 'rollout', actor: 'demo-release-approver', at: '2026-12-10T14:25:00Z', detail: '权重 0% → 10%', revision: 5 },
      ],
      anchors: {
        release_bundle_id: 'R005',
        ontology_version: 'O_demo',
        harness_version: 'H_iter6_c2',
        model_version: 'M_demo',
        data_snapshot: 'D_20261208',
        evaluation_version: 'E_iter6',
      },
    },
  ],
  [
    'R006',
    {
      id: 'R006',
      status: 'blocked_compatibility',
      revision: 1,
      weight_percent: 0,
      compatibility: [
        { id: 'compat.tool_registry', status: 'fail', reason: '候选声明了线上基线未登记的工具' },
        { id: 'compat.prompt_bloat', status: 'pass', reason: 'Prompt/Policy 长度 1.22x ≤ 1.25x' },
      ],
      approvals: [],
      audit: [
        { action: 'compatibility_checked', actor: 'demo-evolution-svc', at: '2026-12-11T08:00:00Z', detail: '兼容性锁失败，拦截发布', revision: 1 },
      ],
      anchors: {
        release_bundle_id: 'R006',
        ontology_version: 'O_demo',
        harness_version: 'H_iter6_c3',
        model_version: 'M_demo',
        data_snapshot: 'D_20261208',
        evaluation_version: 'E_iter6',
      },
    },
  ],
]);

const IDEMPOTENCY = new Map();
const CLOCK = () => new Date().toISOString();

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

function allowedActions(release, identity) {
  if (!identity?.roles.includes('release_approver')) return [];
  if (release.status === 'pending_approval') return ['approve', 'reject'];
  if (release.status === 'canary') return ['rollout'];
  return [];
}

function releaseView(release, identity, detail) {
  const base = {
    id: release.id,
    status: release.status,
    revision: release.revision,
    weight_percent: release.weight_percent,
    allowed_actions: allowedActions(release, identity),
  };
  if (!detail) return base;
  return {
    ...base,
    compatibility: release.compatibility,
    approvals: release.approvals,
    audit: release.audit,
    anchors: release.anchors,
  };
}

function candidateSummary(candidate) {
  return {
    id: candidate.id,
    title: candidate.title,
    domains: candidate.domains,
    status: candidate.status,
  };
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
    { hostname: target.hostname, port: target.port, path: target.pathname + target.search, method: req.method, headers },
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

function decisionHandler(release, identity, body, respond) {
  const { decision, expected_revision: expectedRevision, reason } = body ?? {};
  if (decision !== 'approve' && decision !== 'reject') {
    return respond(422, { detail: 'decision 必须是 approve 或 reject' });
  }
  if (!Number.isInteger(expectedRevision)) {
    return respond(422, { detail: 'expected_revision 必须是整数' });
  }
  if (typeof reason !== 'string' || !reason.trim()) {
    return respond(422, { detail: 'reason 不能为空' });
  }
  if (expectedRevision !== release.revision) {
    return respond(409, { detail: `状态版本陈旧：当前 ${release.revision}，提交 ${expectedRevision}` });
  }
  if (release.status !== 'pending_approval') {
    return respond(409, { detail: `状态 ${release.status} 不允许审批` });
  }
  release.status = decision === 'approve' ? 'approved' : 'rejected';
  release.revision += 1;
  release.approvals.push({ decision, actor: identity.subject, at: CLOCK(), reason });
  release.audit.push({
    action: decision,
    actor: identity.subject,
    at: CLOCK(),
    detail: `pending_approval → ${release.status}`,
    revision: release.revision,
  });
  return respond(200, { release: releaseView(release, identity, true), replayed: false });
}

function rolloutHandler(release, identity, body, respond) {
  const { weight_percent: weight, expected_revision: expectedRevision, reason } = body ?? {};
  if (!Number.isInteger(weight) || weight < 0 || weight > 100) {
    return respond(422, { detail: 'weight_percent 必须是 0..100 的整数百分比' });
  }
  if (!Number.isInteger(expectedRevision)) {
    return respond(422, { detail: 'expected_revision 必须是整数' });
  }
  if (typeof reason !== 'string' || !reason.trim()) {
    return respond(422, { detail: 'reason 不能为空' });
  }
  if (expectedRevision !== release.revision) {
    return respond(409, { detail: `状态版本陈旧：当前 ${release.revision}，提交 ${expectedRevision}` });
  }
  if (release.status !== 'canary' && release.status !== 'approved') {
    return respond(409, { detail: `状态 ${release.status} 不允许调整灰度权重` });
  }
  if (weight > 50) {
    return respond(422, { detail: '超过当前灰度上限 50%' });
  }
  const previous = release.weight_percent;
  release.weight_percent = weight;
  release.revision += 1;
  if (release.status === 'approved') release.status = 'canary';
  release.audit.push({
    action: 'rollout',
    actor: identity.subject,
    at: CLOCK(),
    detail: `权重 ${previous}% → ${weight}%`,
    revision: release.revision,
  });
  return respond(200, { release: releaseView(release, identity, true), replayed: false });
}

async function handleApi(req, res, url) {
  const identity = identityOf(req);
  const path = url.pathname;

  if (path === '/api/evolution/candidates' && req.method === 'GET') {
    if (!identity) return send(res, 401, { detail: '凭据缺失或无效' });
    return send(res, 200, { candidates: CANDIDATES.map(candidateSummary) });
  }

  const candidateMatch = /^\/api\/evolution\/candidates\/([^/]+)$/.exec(path);
  if (candidateMatch && req.method === 'GET') {
    if (!identity) return send(res, 401, { detail: '凭据缺失或无效' });
    const candidate = CANDIDATES.find((item) => item.id === decodeURIComponent(candidateMatch[1]));
    if (!candidate) return send(res, 404, { detail: '候选不存在或当前身份不可见' });
    return send(res, 200, { ...candidateSummary(candidate), ...candidate });
  }

  if (path === '/api/releases' && req.method === 'GET') {
    if (!identity) return send(res, 401, { detail: '凭据缺失或无效' });
    if (!identity.roles.includes('release_approver') && !identity.roles.includes('release_viewer')) {
      return send(res, 403, { detail: '当前身份没有版本中心入口' });
    }
    return send(res, 200, {
      releases: [...RELEASES.values()].map((release) => releaseView(release, identity, false)),
    });
  }

  const releaseMatch = /^\/api\/releases\/([^/]+)$/.exec(path);
  if (releaseMatch && req.method === 'GET') {
    if (!identity) return send(res, 401, { detail: '凭据缺失或无效' });
    if (!identity.roles.includes('release_approver') && !identity.roles.includes('release_viewer')) {
      return send(res, 403, { detail: '当前身份没有版本中心入口' });
    }
    const release = RELEASES.get(decodeURIComponent(releaseMatch[1]));
    if (!release) return send(res, 404, { detail: '发布包不存在或当前身份不可见' });
    return send(res, 200, releaseView(release, identity, true));
  }

  const actionMatch = /^\/api\/releases\/([^/]+)\/(decision|rollout)$/.exec(path);
  if (actionMatch && req.method === 'POST') {
    if (!identity) return send(res, 401, { detail: '凭据缺失或无效' });
    if (!identity.roles.includes('release_approver')) {
      return send(res, 403, { detail: '当前身份没有该操作权限' });
    }
    const release = RELEASES.get(decodeURIComponent(actionMatch[1]));
    if (!release) return send(res, 404, { detail: '发布包不存在或当前身份不可见' });
    const key = req.headers['idempotency-key'];
    if (typeof key !== 'string' || !key.trim()) {
      return send(res, 422, { detail: '缺少 Idempotency-Key' });
    }
    const body = await readBody(req);
    if (body === null) return send(res, 422, { detail: '请求体不是合法 JSON' });
    const fingerprint = `${req.method} ${path} ${JSON.stringify(body)}`;
    const recorded = IDEMPOTENCY.get(key);
    if (recorded) {
      // 幂等键只属于签名它的身份；同身份同体重放返回当前发布包并标记 replayed，不改状态。
      if (recorded.actor !== identity.subject) {
        return send(res, 403, { detail: '幂等键属于另一签名身份' });
      }
      if (recorded.fingerprint !== fingerprint) {
        return send(res, 409, { detail: '幂等键已被另一操作占用' });
      }
      return send(res, 200, { release: releaseView(release, identity, true), replayed: true });
    }
    const respond = (status, payload) => {
      if (status === 200) IDEMPOTENCY.set(key, { fingerprint, actor: identity.subject });
      return send(res, status, payload);
    };
    return actionMatch[2] === 'decision'
      ? decisionHandler(release, identity, body, respond)
      : rolloutHandler(release, identity, body, respond);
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
  process.stdout.write(`D06 样例服务已启动：http://127.0.0.1:${PORT}（上游 ${UPSTREAM}）\n`);
});
