"""Settings and seeded Demo assets shared by the API, CLI and one-shot jobs."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

PACKAGE_ROOT = Path(__file__).resolve().parent
PROJECT_ROOT = PACKAGE_ROOT.parents[1]
DEFAULT_MIGRATION_DIR = PROJECT_ROOT / "docker" / "migrations"
DEFAULT_SEED_FILE = PROJECT_ROOT / "docker" / "seed" / "demo-v1.json"
DEMO_VERSION = "demo-v1"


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
    seed: int = 20261211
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
        )

    def langfuse_configured(self) -> bool:
        return bool(self.langfuse_host and self.langfuse_public_key and self.langfuse_secret_key)


def load_seed_document(seed_file: Path) -> dict[str, Any]:
    document = json.loads(seed_file.read_text(encoding="utf-8"))
    if document.get("demo_version") != DEMO_VERSION:
        raise ValueError(
            f"Seed file {seed_file} declares {document.get('demo_version')!r}, "
            f"expected {DEMO_VERSION!r}.",
        )
    return document


def read_migrations(migration_dir: Path) -> list[tuple[str, str]]:
    return [(path.name, path.read_text(encoding="utf-8")) for path in sorted(migration_dir.glob("*.sql"))]
