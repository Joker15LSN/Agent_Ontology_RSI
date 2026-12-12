"""Settings and seeded Demo assets shared by the API, CLI and one-shot jobs."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

PACKAGE_ROOT = Path(__file__).resolve().parent
PROJECT_ROOT = PACKAGE_ROOT.parents[1]
DEFAULT_MIGRATION_DIR = PROJECT_ROOT / "docker" / "migrations"
DEFAULT_SEED_FILE = PROJECT_ROOT / "docker" / "seed" / "demo-v1.json"
# 迭代 3 的本体资产版本。它与 demo-v1 的工作台锚点并行：本体读取只认这个版本的文件与
# ``ontology.release`` 的 current 行，请求参数里没有"版本"这个字段可填。
ONTOLOGY_SEED_FILE = PROJECT_ROOT / "docker" / "seed" / "ontology-v1.json"
# 迭代 4 的治理资产版本：事件/工单/题库/探针注册表全部版本化，独立于本体种子文档。
GOVERNANCE_SEED_FILE = PROJECT_ROOT / "docker" / "seed" / "governance-v1.json"
GOVERNANCE_ASSETS_VERSION = "gov-v1"
# 迭代 5：可进化层资产与后端业务事实各自成版本。demo-v1 逐字不动，D01–D04 的入口与
# 版本契约因此不受影响；新增的发布包、场景脚本与人力组织域事实都走这一份资产。
HARNESS_ASSETS_DIR = PROJECT_ROOT / "docker" / "harness" / "v1"
HARNESS_ASSETS_VERSION = "harness-assets-v1"
# 迭代 6：候选 harness 的可进化层走 v2 资产树——v1 逐字不动，基线运行不受影响。
# 清单自报版本，装载方按声明的版本校验，版本对不上即拒绝装配（同 HarnessAssets 的规则）。
HARNESS_ASSETS_V2_DIR = PROJECT_ROOT / "docker" / "harness" / "v2"
HARNESS_ASSETS_V2_VERSION = "harness-assets-v2"
HARNESS_SEED_FILE = PROJECT_ROOT / "docker" / "seed" / "harness-v1.json"
HARNESS_SEED_VERSION = "harness-v1"
EXPERIENCE_SEED_FILE = PROJECT_ROOT / "docker" / "seed" / "experience-v1.json"
EXPERIENCE_SEED_VERSION = "exp-v1"
# 迭代 6：离线优化面的候选池、成对复验报告与版本中心 GitOps 注册定义共用这一份种子。
EVOLUTION_SEED_FILE = PROJECT_ROOT / "docker" / "seed" / "evolution-v1.json"
EVOLUTION_SEED_VERSION = "evo-v3"
# 迭代 7：双层归因与配对反事实评测的案例、轴视图与统计口径共用这一份种子。
# 案例只在这里登记——在线入口受理的是已登记的 case_id，标准答案与 Oracle 指令无来源可写。
COUNTERFACTUAL_SEED_FILE = PROJECT_ROOT / "docker" / "seed" / "counterfactual-v1.json"
COUNTERFACTUAL_SEED_VERSION = "cf-v1"
# 迭代 8：持久化调度的预算/事件/题库/角色契约/L4 模板/AGE 输入/跨域演示脚本共用这一份种子。
# 常驻 HTTP 面与 Worker 读同一份，杜绝"页面一套数、执行另一套数"；模拟时钟也只认服务端配置。
SCHEDULER_SEED_FILE = PROJECT_ROOT / "docker" / "seed" / "scheduler-v1.json"
SCHEDULER_SEED_VERSION = "sched-v1"
DEMO_VERSION = "demo-v1"

# 迭代 2 的评测资产锚点。它们与 demo-v1 的工作台锚点并行：工作台仍读
# ``D_demo``／``E_demo``，评测回放绑定冻结快照与题库版本，互不覆盖。
# ds-iter2-v2 重造了固定集：五个 family 改为独立输入叉乘枚举，
# smoke/core/dev/blind 的题干两两互异（快照事实与 D_iter2_20261211 不变）。
EVAL_DATASET_VERSION = "ds-iter2-v2"
EVAL_ASSETS_VERSION = "eval-assets-v2"
EVALUATION_VERSION = "eval-v1"
EVAL_MODEL_VERSION = "M_demo"
EVAL_SNAPSHOT_ID = "D_iter2_20261211"
EVAL_SEED = 20261211

# Demo 凭据是本机隔离资产：签发用的密钥与有效期都写在 README，便于独立复验。
DEMO_SECRET = "ontology-rsi-demo-bearer-secret"
DEMO_TOKEN_IAT = 1796947200  # 2026-12-11T00:00:00Z，固定值使文档里的令牌可复现
DEMO_TOKEN_TTL_DAYS = 180
DEMO_APP_DATABASE_URL = "postgresql://demo_app:demo_app@db:5432/ontology_demo"
# 离线演化写侧凭据刻意**没有**代码内默认值（T06 三轮阻塞 2）：只有 compose 里显式注入
# ONTOLOGY_EVOLUTION_DATABASE_URL 的一次性进程（evolution-writer / experience-funnel /
# migrate）才拿得到 demo_evolution；在线 api 即使被要求跑离线写命令也造不出这条连接。
# 迭代 3：本体只读身份。api 与 mcp 两个容器只能拿到这条串，工作台身份 demo_app 对
# ontology schema 没有使用权，因此页面侧不可能绕过网关直连本体表。
DEMO_ONTOLOGY_DATABASE_URL = "postgresql://demo_ontology:demo_ontology@db:5432/ontology_demo"
# 迭代 4：治理面三条独立身份——账本读写、候选物化（仅 O_demo_ 前缀可写）、只读探针。
# 三者都与页面身份 demo_app、在线只读身份 demo_ontology 分离（规格"离线候选写入使用
# 独立身份"），正常订单与指标读数通道不受影响。
DEMO_GOVERNANCE_DATABASE_URL = "postgresql://demo_governance:demo_governance@db:5432/ontology_demo"
DEMO_CANDIDATE_DATABASE_URL = "postgresql://demo_candidate_writer:demo_candidate_writer@db:5432/ontology_demo"
DEMO_PROBE_DATABASE_URL = "postgresql://demo_probe:demo_probe@db:5432/ontology_demo"
# 迭代 6：版本中心身份。api 容器持有一条串即可——读取门控证据与灰度路由、写入发布决策与
# 权重都归它；优化面的候选与报告表对该身份只有 SELECT，写入口径只在离线命令里（0011）。
DEMO_RELEASE_DATABASE_URL = "postgresql://demo_release:demo_release@db:5432/ontology_demo"


def _env(name: str, default: str = "") -> str:
    value = os.environ.get(name)
    return default if value is None or value.strip() == "" else value.strip()


@dataclass(frozen=True)
class Settings:
    database_url: str
    store_backend: str
    otel_endpoint: str
    tempo_url: str
    observability_enabled: bool
    service_name: str
    experience_dir: Path
    migration_dir: Path
    seed_file: Path
    frame_pacing_ms: int
    langfuse_host: str = ""
    langfuse_public_key: str = ""
    langfuse_secret_key: str = ""
    seed: int = EVAL_SEED
    demo_secret: str = DEMO_SECRET
    demo_token_iat: int = DEMO_TOKEN_IAT
    demo_token_ttl_days: int = DEMO_TOKEN_TTL_DAYS
    app_database_url: str = DEMO_APP_DATABASE_URL
    evolution_database_url: str = ""  # 仅离线写侧进程经 env 注入，见上方注释
    ontology_database_url: str = ""
    ontology_seed_file: Path = ONTOLOGY_SEED_FILE
    governance_database_url: str = DEMO_GOVERNANCE_DATABASE_URL
    candidate_database_url: str = DEMO_CANDIDATE_DATABASE_URL
    probe_database_url: str = DEMO_PROBE_DATABASE_URL
    governance_seed_file: Path = GOVERNANCE_SEED_FILE
    harness_assets_dir: Path = HARNESS_ASSETS_DIR
    harness_seed_file: Path = HARNESS_SEED_FILE
    experience_seed_file: Path = EXPERIENCE_SEED_FILE
    # 迭代 6：v2 候选资产树、优化面种子与版本中心身份各自独立，缺失时在线运行回退基线。
    harness_assets_v2_dir: Path = HARNESS_ASSETS_V2_DIR
    evolution_seed_file: Path = EVOLUTION_SEED_FILE
    # 迭代 7：双层归因与配对反事实评测的预置案例（判分口径与 Oracle 指令只活在这份种子与离线链里）。
    counterfactual_seed_file: Path = COUNTERFACTUAL_SEED_FILE
    # 迭代 8：调度面唯一事实源（预算阈值、事件台账、四域题库口径、L4 模板、AGE 输入、跨域演示脚本）。
    scheduler_seed_file: Path = SCHEDULER_SEED_FILE
    release_database_url: str = DEMO_RELEASE_DATABASE_URL
    # 迭代 5 的工作区：内核把压缩上下文与超大工具结果落到这里。它只是 offloader 的落点，
    # 工作区自带的文件/命令工具不会因此注册（工具集合只来自发布包的工具注册表）。
    workspace_dir: Path = PROJECT_ROOT / "data" / "workspace"
    snapshot_id: str = EVAL_SNAPSHOT_ID
    demo_clock: str = ""
    extra: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_env(cls) -> "Settings":
        mode = _env("ONTOLOGY_OBSERVABILITY", "off").lower()
        return cls(
            database_url=_env("DATABASE_URL"),
            store_backend=_env("ONTOLOGY_STORE", "postgres").lower(),
            otel_endpoint=_env(
                "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
                "http://otel-collector:4318/v1/traces",
            ),
            observability_enabled=mode in {"1", "true", "on", "enabled"},
            tempo_url=_env("TEMPO_URL", "http://tempo:3200"),
            service_name=_env("OTEL_SERVICE_NAME", "ontology-rsi-api"),
            experience_dir=Path(_env("EXPERIENCE_DIR", "/app/data/experience")),
            migration_dir=Path(_env("MIGRATION_DIR", str(DEFAULT_MIGRATION_DIR))),
            seed_file=Path(_env("SEED_FILE", str(DEFAULT_SEED_FILE))),
            frame_pacing_ms=int(_env("DEMO_FRAME_PACING_MS", "12")),
            # Demo credentials only: they bootstrap the local Langfuse project.
            langfuse_host=_env("LANGFUSE_HOST"),
            langfuse_public_key=_env("LANGFUSE_PUBLIC_KEY"),
            langfuse_secret_key=_env("LANGFUSE_SECRET_KEY"),
            # 评测侧配置：种子与快照锚点决定题库能否复现，容器身份决定能读到什么。
            seed=int(_env("EVAL_SEED", str(EVAL_SEED))),
            demo_secret=_env("ONTOLOGY_DEMO_SECRET", DEMO_SECRET),
            demo_token_ttl_days=int(_env("DEMO_TOKEN_TTL_DAYS", str(DEMO_TOKEN_TTL_DAYS))),
            app_database_url=_env("ONTOLOGY_APP_DATABASE_URL", DEMO_APP_DATABASE_URL),
            evolution_database_url=_env("ONTOLOGY_EVOLUTION_DATABASE_URL"),
            # 本体读取默认走 PostgreSQL 只读身份；留空时退回内存种子适配器（单测与离线复核用）。
            ontology_database_url=_env("ONTOLOGY_ONTOLOGY_DATABASE_URL"),
            ontology_seed_file=Path(_env("ONTOLOGY_SEED_FILE", str(ONTOLOGY_SEED_FILE))),
            governance_database_url=_env("ONTOLOGY_GOVERNANCE_DATABASE_URL", DEMO_GOVERNANCE_DATABASE_URL),
            candidate_database_url=_env("ONTOLOGY_CANDIDATE_DATABASE_URL", DEMO_CANDIDATE_DATABASE_URL),
            probe_database_url=_env("ONTOLOGY_PROBE_DATABASE_URL", DEMO_PROBE_DATABASE_URL),
            governance_seed_file=Path(_env("GOVERNANCE_SEED_FILE", str(GOVERNANCE_SEED_FILE))),
            harness_assets_dir=Path(_env("HARNESS_ASSET_DIR", str(HARNESS_ASSETS_DIR))),
            harness_seed_file=Path(_env("HARNESS_SEED_FILE", str(HARNESS_SEED_FILE))),
            experience_seed_file=Path(_env("EXPERIENCE_SEED_FILE", str(EXPERIENCE_SEED_FILE))),
            harness_assets_v2_dir=Path(_env("HARNESS_ASSET_V2_DIR", str(HARNESS_ASSETS_V2_DIR))),
            evolution_seed_file=Path(_env("EVOLUTION_SEED_FILE", str(EVOLUTION_SEED_FILE))),
            counterfactual_seed_file=Path(_env("COUNTERFACTUAL_SEED_FILE", str(COUNTERFACTUAL_SEED_FILE))),
            scheduler_seed_file=Path(_env("SCHEDULER_SEED_FILE", str(SCHEDULER_SEED_FILE))),
            release_database_url=_env("ONTOLOGY_RELEASE_DATABASE_URL", DEMO_RELEASE_DATABASE_URL),
            workspace_dir=Path(_env("ONTOLOGY_WORKSPACE_DIR", str(PROJECT_ROOT / "data" / "workspace"))),
            snapshot_id=_env("ONTOLOGY_SNAPSHOT_ID", EVAL_SNAPSHOT_ID),
            demo_clock=_env("ONTOLOGY_DEMO_CLOCK"),
        )

    def langfuse_configured(self) -> bool:
        return bool(self.langfuse_host and self.langfuse_public_key and self.langfuse_secret_key)


def load_seed_document(seed_file: Path) -> dict[str, Any]:
    document = json.loads(seed_file.read_text(encoding="utf-8"))
    if document.get("demo_version") != DEMO_VERSION:
        raise ValueError(
            f"Seed file {seed_file} declares {document.get('demo_version')!r}, expected {DEMO_VERSION!r}.",
        )
    return document


def load_versioned_document(seed_file: Path, key: str, expected: str) -> dict[str, Any]:
    """Read a versioned seed document, refusing a version it was not written for."""
    document = json.loads(seed_file.read_text(encoding="utf-8"))
    declared = document.get(key)
    if declared != expected:
        raise ValueError(f"Seed file {seed_file} declares {key}={declared!r}, expected {expected!r}.")
    return document


def read_migrations(migration_dir: Path) -> list[tuple[str, str]]:
    return [(path.name, path.read_text(encoding="utf-8")) for path in sorted(migration_dir.glob("*.sql"))]


def parse_clock(value: str) -> datetime:
    """Parse a Demo clock value; a bare date means midnight UTC on that day."""
    text = value.strip().replace("Z", "+00:00")
    moment = datetime.fromisoformat(text)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc)


def clock_now(settings: Settings) -> datetime:
    """The time the Demo reasons about: an injected clock, or the real wall clock.

    Freeze-window checks take their time from here so an acceptance run can pin
    the clock and replay the same decision in any container.
    """
    if settings.demo_clock:
        return parse_clock(settings.demo_clock)
    return datetime.now(timezone.utc)
