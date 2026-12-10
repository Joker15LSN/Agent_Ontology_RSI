"""Offline desensitization: persisted trajectories in, safe corpus records out.

The corpus is the offline counterpart of the online run flow.  It keeps the
interface deliberately narrow — :func:`append_experience` and
:func:`read_experience` — and makes three decisions that a caller must not have to
repeat:

* only a *field allowlist* survives, so a future tool that returns personal
  data cannot leak into the corpus merely because it started emitting an event;
* every surviving string goes through :data:`REDACTION_VERSION` rules, and the
  record states which kinds were hit so a reviewer can sample exactly those;
* a field whose *name* says money is scrubbed by structure, because
  ``{"repaired_amount_wan": "2450.00"}`` carries no currency unit for a text
  rule to anchor on.  The key survives with a placeholder so the §5.1 event
  shape and the sibling counts and booleans stay readable.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Sequence

REDACTION_VERSION = "redact-v4"
CORPUS_FILE = "corpus.jsonl"
AMOUNT_PLACEHOLDER = "[已脱敏:金额]"

_ENVELOPE_KEYS = {
    "enterprise.release_bundle_id": "release_bundle_id",
    "enterprise.ontology_version": "ontology_version",
    "enterprise.harness_version": "harness_version",
    "enterprise.model_version": "model_version",
    "enterprise.data_snapshot": "data_snapshot",
    "enterprise.evaluation_version": "evaluation_version",
}


@dataclass(frozen=True)
class RedactionRule:
    kind: str
    pattern: re.Pattern[str]
    replacement: str


REDACTION_RULES: tuple[RedactionRule, ...] = (
    RedactionRule("email", re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}"), "[已脱敏:邮箱]"),
    RedactionRule("employee_no", re.compile(r"(?:工号|员工号)\s*[:：]?\s*[A-Za-z0-9_-]{2,}"), "[已脱敏:工号]"),
    RedactionRule("employee_no", re.compile(r"EMP\d{3,}", re.IGNORECASE), "[已脱敏:工号]"),
    # Hex ids are part of every trajectory, so a digit run only counts as phone or
    # identity number when neither neighbour is a hex character.
    RedactionRule("phone", re.compile(r"(?<![\da-fA-F])1[3-9]\d{9}(?![\da-fA-F])"), "[已脱敏:手机号]"),
    RedactionRule("id_card", re.compile(r"(?<![\da-fA-F])\d{17}[0-9Xx](?![\da-fA-F])"), "[已脱敏:证件号]"),
    # Anchored on a currency-unit tail so bare years, counts, ids and hex
    # anchors stay; the unit is consumed with the number so no digit-unit
    # fragment reads back as a still-sensitive amount.
    RedactionRule(
        "amount",
        re.compile(r"(?<![\d.])\d[\d,]*(?:\.\d+)?\s*(?:亿|千万|百万|万|美)?\s*元(?![素首年])"),
        AMOUNT_PLACEHOLDER,
    ),
    RedactionRule(
        "person_name",
        re.compile(r"[张李王赵孙周吴郑钱陈褚卫蒋沈韩杨朱秦尤许何吕施][一-龥]{1,2}"),
        "[已脱敏:姓名]",
    ),
)


def redact(text: str) -> tuple[str, list[str]]:
    """Scrub one string, returning the safe form and the rule kinds that fired."""
    hits: list[str] = []
    for rule in REDACTION_RULES:
        text, count = rule.pattern.subn(rule.replacement, text)
        if count and rule.kind not in hits:
            hits.append(rule.kind)
    return text, hits


# Money-named fields are sensitive by name, not by spelling: the compliance
# guard hands over an already-normalized reading such as "2450.00", which carries
# no currency unit for the textual rule above to anchor on.  Words are matched as
# whole tokens so `contract_count`, `latency_ms` and `task_count` stay untouched.
_AMOUNT_KEY = re.compile(
    r"(?:^|_)(?:amount|money|fee|price|cost|revenue|income|budget|principal"
    r"|profit|discount|salary|wage)(?:_|$)|_(?:wan|yuan)$",
    re.IGNORECASE,
)


def _is_amount_key(key: Any) -> bool:
    return isinstance(key, str) and _AMOUNT_KEY.search(key) is not None


def _is_recoverable_amount(value: Any, under_amount_key: bool) -> bool:
    """Whether this leaf is a money reading that still has to be masked."""
    return (
        under_amount_key
        and not isinstance(value, bool)
        and isinstance(value, str | int | float)
        and value != AMOUNT_PLACEHOLDER
    )


def _sanitize(value: Any, hits: list[str], *, amount: bool = False) -> Any:
    """Copy one decoded payload node, masking money fields and scrubbing strings."""
    if isinstance(value, dict):
        return {
            key: _sanitize(item, hits, amount=amount or _is_amount_key(key))
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [_sanitize(item, hits, amount=amount) for item in value]
    if _is_recoverable_amount(value, amount):
        hits.append("amount")
        return AMOUNT_PLACEHOLDER
    if isinstance(value, str):
        safe, found = redact(value)
        hits.extend(found)
        return safe
    return value


def _raw_amount_paths(value: Any, *, amount: bool = False, path: str = "") -> list[str]:
    """Where a document still keeps a recoverable amount under a money-named key."""
    if isinstance(value, dict):
        return [
            spot
            for key, item in value.items()
            for spot in _raw_amount_paths(
                item,
                amount=amount or _is_amount_key(key),
                path=f"{path}.{key}",
            )
        ]
    if isinstance(value, (list, tuple)):
        return [
            spot
            for index, item in enumerate(value)
            for spot in _raw_amount_paths(item, amount=amount, path=f"{path}[{index}]")
        ]
    return [path] if _is_recoverable_amount(value, amount) else []


def build_record(row: dict[str, Any]) -> dict[str, Any]:
    """Project one stored trajectory onto the corpus record."""
    envelope = row.get("envelope") or {}
    record: dict[str, Any] = {
        "trace_id": row.get("trace_id") or envelope.get("trace_id"),
        "created_at": row.get("created_at"),
        "question_id": row.get("question_id"),
        "demo_version": row.get("demo_version"),
        "redaction_version": REDACTION_VERSION,
        "duration_ms": int(row.get("duration_ms") or 0),
        "event_names": [event.get("name") for event in row.get("events") or []],
    }
    for source, target in _ENVELOPE_KEYS.items():
        record[target] = envelope.get(source)

    hits: list[str] = []
    for field in ("prompt", "answer"):
        value = str(row.get(field) or "")
        safe, found = redact(value)
        record[field] = safe
        hits.extend(found)
    events: list[dict[str, Any]] = []
    for event in row.get("events") or []:
        payload_hits: list[str] = []
        payload = _sanitize(event.get("payload") or {}, payload_hits)
        hits.extend(payload_hits)
        events.append({"name": event.get("name"), "payload": payload})
    record["events"] = events
    record["redacted_kinds"] = sorted(set(hits))
    return record


def corpus_path(experience_dir: Path | str) -> Path:
    return Path(experience_dir) / CORPUS_FILE


def append_experience(
    store: Any,
    experience_dir: Path | str,
    *,
    limit: int = 100,
    only_succeeded: bool = True,
) -> dict[str, int]:
    """Append desensitized corpus records for the newest stored trajectories."""
    target = corpus_path(experience_dir)
    target.parent.mkdir(parents=True, exist_ok=True)
    rows = store.recent_traces(limit)
    available = len(rows)
    if only_succeeded:
        rows = [row for row in rows if row.get("status") == "succeeded"]
    records = [build_record(row) for row in rows]
    with target.open("a", encoding="utf-8") as handle:
        for record in records:
            handle.write(json.dumps(record, ensure_ascii=False) + "\n")
    return {
        "appended": len(records),
        "with_redaction": sum(1 for record in records if record["redacted_kinds"]),
        "skipped": available - len(records),
    }


def read_experience(experience_dir: Path | str, limit: int = 20) -> list[dict[str, Any]]:
    """Return the most recent corpus records, newest first."""
    target = corpus_path(experience_dir)
    if not target.exists():
        return []
    lines = [line for line in target.read_text(encoding="utf-8").splitlines() if line.strip()]
    records = [json.loads(line) for line in lines[-limit:]]
    return list(reversed(records))


def scan_for_leaks(records: Sequence[dict[str, Any]]) -> list[str]:
    """Self-check helper: report corpus records that still match a rule.

    The textual pass alone would call ``{"repaired_amount_wan": "2450.00"}``
    clean, so the structured pass runs over the decoded record as well.
    """
    flagged: list[str] = []
    for record in records:
        text = json.dumps(record, ensure_ascii=False)
        for rule in REDACTION_RULES:
            if rule.pattern.search(text):
                flagged.append(f"{record.get('trace_id')}: {rule.kind}")
        for path in _raw_amount_paths(record):
            flagged.append(f"{record.get('trace_id')}: amount@{path.lstrip('.')}")
    return flagged
