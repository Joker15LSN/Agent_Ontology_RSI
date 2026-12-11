/**
 * 版本中心与同源后端之间的唯一接口层（迭代 6）。
 *
 * 身份与权限
 * - 四个入口（列表、详情、审批、灰度）都带 `Authorization: Bearer <Demo 凭据>`；凭据由调用方传入，
 *   只存在于当前页面会话，本模块不写持久化存储、URL 或静态资源。
 * - 可发布包、可执行动作与审批等级全部由服务端按已验证身份、租户与治理等级判定；请求体只有
 *   `decision`／`weight_percent`／`expected_revision`／`reason`，不带任何身份、租户或状态字段。
 *   本模块不推断门控结果，也不从候选或兼容性数据推导"能不能发"。
 * - 401 → `unauthenticated`，403 → `forbidden`（已知身份但无该动作权限），404 → `not_found`
 *   （不可见按不存在处理），409 → `conflict`（陈旧版本、非法状态转换或幂等冲突），422 → `invalid_input`。
 *
 * 版本与幂等
 * - 提交必须带 `expected_revision`；`Idempotency-Key` 由调用方按"一次操作"生成并原样重放：
 *   同一次操作的重试复用同一键，新的操作换新键。本模块不缓存、不去重，重放安全由服务端保证。
 * - 两个 POST 的成功响应是信封 `{release, replayed}`：`replayed` 为真表示服务端判定这是同键同体同身份的
 *   重放、状态未被再次修改；GET 详情仍是裸的发布包结构。信封形状不符按 `invalid` 处理，不静默降级。
 * - 成功返回更新后的发布包结构；详情段（兼容性、审批、审计、锚点）允许缺省，缺省即"服务端本次未提供"，
 *   由调用方重新读取详情收敛，页面不把缺省当通过。
 */

import { describeError, readErrorDetail } from './http';
import {
  asRecord,
  ContractError,
  parseEntries,
  parseJson,
  parseRows,
  readArray,
  readBoolean,
  readInteger,
  readString,
  readStrings,
  type Entry,
  type FieldRow,
} from './records';

export type { Entry, FieldRow };

export type ReleaseAction = 'approve' | 'reject' | 'rollout';

export const RELEASE_ACTIONS: ReleaseAction[] = ['approve', 'reject', 'rollout'];

export function isReleaseAction(value: string): value is ReleaseAction {
  return (RELEASE_ACTIONS as string[]).includes(value);
}

export type ReleaseSummary = {
  id: string;
  status: string;
  revision: number;
  weight_percent: number;
  allowed_actions: string[];
};

export type ReleaseDetail = ReleaseSummary & {
  compatibility: Entry[] | null;
  approvals: Entry[];
  audit: Entry[];
  anchors: FieldRow[];
};

/** 两个 POST 的成功信封：更新后的发布包结构 + 服务端的重放判定。 */
export type ReleaseOutcome = { release: ReleaseDetail; replayed: boolean };

export type ReleaseFailureKind =
  | 'unauthenticated'
  | 'forbidden'
  | 'not_found'
  | 'conflict'
  | 'invalid_input'
  | 'invalid'
  | 'unavailable';

export class ReleaseError extends Error {
  readonly kind: ReleaseFailureKind;

  constructor(kind: ReleaseFailureKind, message: string) {
    super(message);
    this.name = 'ReleaseError';
    this.kind = kind;
  }
}

export type DecisionInput = {
  releaseId: string;
  decision: 'approve' | 'reject';
  reason: string;
  expectedRevision: number;
  idempotencyKey: string;
};

export type RolloutInput = {
  releaseId: string;
  weightPercent: number;
  reason: string;
  expectedRevision: number;
  idempotencyKey: string;
};

export type ReleaseSession = {
  listReleases(signal?: AbortSignal): Promise<ReleaseSummary[]>;
  readRelease(releaseId: string, signal?: AbortSignal): Promise<ReleaseDetail>;
  submitDecision(input: DecisionInput, signal?: AbortSignal): Promise<ReleaseOutcome>;
  submitRollout(input: RolloutInput, signal?: AbortSignal): Promise<ReleaseOutcome>;
};

const APPROVAL_LABEL_KEYS = ['decision', 'actor', 'id', 'at'];
const AUDIT_LABEL_KEYS = ['action', 'event', 'id', 'at', 'actor'];

function toReleaseError(cause: unknown): ReleaseError {
  if (cause instanceof ReleaseError) return cause;
  if (cause instanceof ContractError) return new ReleaseError('invalid', cause.message);
  return new ReleaseError('unavailable', describeError(cause));
}

function parseSummary(value: unknown, context: string): ReleaseSummary {
  const source = asRecord(value, context);
  const weight = readInteger(source, 'weight_percent', context);
  if (weight < 0 || weight > 100) throw new ContractError(`${context}.weight_percent 超出 0..100`);
  return {
    id: readString(source, 'id', context),
    status: readString(source, 'status', context),
    revision: readInteger(source, 'revision', context),
    weight_percent: weight,
    allowed_actions: readStrings(source, 'allowed_actions', context),
  };
}

function parseDetail(value: unknown, context = 'ReleaseDetail'): ReleaseDetail {
  const source = asRecord(value, context);
  const compatibility = source.compatibility;
  return {
    ...parseSummary(source, context),
    compatibility:
      compatibility === null || compatibility === undefined
        ? null
        : parseEntries(compatibility, `${context}.compatibility`, ['id', 'label', 'name', 'status']),
    approvals: parseEntries(source.approvals, `${context}.approvals`, APPROVAL_LABEL_KEYS),
    audit: parseEntries(source.audit, `${context}.audit`, AUDIT_LABEL_KEYS),
    anchors: parseRows(source.anchors, `${context}.anchors`),
  };
}

function parseOutcome(value: unknown, context = 'ReleaseOutcome'): ReleaseOutcome {
  const source = asRecord(value, context);
  return {
    release: parseDetail(source.release, `${context}.release`),
    replayed: readBoolean(source, 'replayed', context),
  };
}

async function failureFrom(response: Response): Promise<ReleaseError> {
  const detail = await readErrorDetail(response);
  const suffix = detail ? `（${detail}）` : '';
  if (response.status === 401) {
    return new ReleaseError('unauthenticated', `版本中心拒绝访问：凭据缺失或无效${suffix}`);
  }
  if (response.status === 403) {
    return new ReleaseError('forbidden', `当前身份没有该操作权限${suffix}`);
  }
  if (response.status === 404) {
    return new ReleaseError('not_found', `发布包不存在或当前身份不可见${suffix}`);
  }
  if (response.status === 409) {
    return new ReleaseError('conflict', `提交被拒绝：版本陈旧、状态转换非法或幂等键冲突${suffix}`);
  }
  if (response.status === 422) {
    return new ReleaseError('invalid_input', `提交输入无效${suffix}`);
  }
  return new ReleaseError('unavailable', `请求失败（HTTP ${response.status}）${suffix}`);
}

/**
 * 凭据为空时表示匿名访问：不带 `Authorization`，由服务端返回 401。
 */
export function openReleaseSession(credential: string): ReleaseSession {
  const token = credential.trim();
  const authorization: Record<string, string> = token ? { Authorization: `Bearer ${token}` } : {};

  async function send(
    path: string,
    init: { method?: string; body?: string; idempotencyKey?: string } = {},
    signal?: AbortSignal,
  ): Promise<Response> {
    const headers: Record<string, string> = { Accept: 'application/json', ...authorization };
    if (init.body !== undefined) headers['Content-Type'] = 'application/json';
    if (init.idempotencyKey !== undefined) headers['Idempotency-Key'] = init.idempotencyKey;
    try {
      return await fetch(path, { method: init.method ?? 'GET', headers, body: init.body, signal });
    } catch (cause) {
      if (signal?.aborted) throw cause;
      throw new ReleaseError('unavailable', `无法连接版本中心：${describeError(cause)}`);
    }
  }

  async function readJson(
    path: string,
    init: { method?: string; body?: string; idempotencyKey?: string } = {},
    signal?: AbortSignal,
  ): Promise<unknown> {
    const response = await send(path, init, signal);
    if (!response.ok) throw await failureFrom(response);
    return parseJson(await response.text(), '版本中心响应');
  }

  async function guard<T>(signal: AbortSignal | undefined, run: () => Promise<T>): Promise<T> {
    try {
      return await run();
    } catch (cause) {
      if (signal?.aborted) throw cause;
      throw toReleaseError(cause);
    }
  }

  function requireRevision(expectedRevision: number): void {
    if (!Number.isInteger(expectedRevision)) {
      throw new ReleaseError('invalid_input', 'expected_revision 必须是整数');
    }
  }

  return {
    listReleases(signal) {
      return guard(signal, async () => {
        const payload = asRecord(await readJson('/api/releases', {}, signal), 'ReleaseList');
        return readArray(payload, 'releases', 'ReleaseList').map((item, index) =>
          parseSummary(item, `ReleaseSummary[${index}]`),
        );
      });
    },

    readRelease(releaseId, signal) {
      return guard(signal, async () =>
        parseDetail(await readJson(`/api/releases/${encodeURIComponent(releaseId)}`, {}, signal)),
      );
    },

    submitDecision(input, signal) {
      return guard(signal, async () => {
        requireRevision(input.expectedRevision);
        return parseOutcome(
          await readJson(
            `/api/releases/${encodeURIComponent(input.releaseId)}/decision`,
            {
              method: 'POST',
              idempotencyKey: input.idempotencyKey,
              body: JSON.stringify({
                decision: input.decision,
                expected_revision: input.expectedRevision,
                reason: input.reason,
              }),
            },
            signal,
          ),
        );
      });
    },

    submitRollout(input, signal) {
      return guard(signal, async () => {
        requireRevision(input.expectedRevision);
        if (!Number.isInteger(input.weightPercent)) {
          throw new ReleaseError('invalid_input', 'weight_percent 必须是整数百分比');
        }
        return parseOutcome(
          await readJson(
            `/api/releases/${encodeURIComponent(input.releaseId)}/rollout`,
            {
              method: 'POST',
              idempotencyKey: input.idempotencyKey,
              body: JSON.stringify({
                weight_percent: input.weightPercent,
                expected_revision: input.expectedRevision,
                reason: input.reason,
              }),
            },
            signal,
          ),
        );
      });
    },
  };
}
