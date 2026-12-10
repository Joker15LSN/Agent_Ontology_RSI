"""Operator entrypoints: bootstrap, run, retrieve, compensate, desensitize, self-check.

Every command reads the same environment as the API and prints JSON, so an
acceptance run can be replayed from a shell without any client code.
"""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import json
import sys
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from .contracts import SemanticEventName, event_names, missing_core_fields
from .experience import append_experience, corpus_path, read_experience, scan_for_leaks
from .harness import RunHarness
from .offline import summarize_trace
from .online import generate_demo_trace
from .runtime import Settings
from .store import StoreUnavailable, build_store
from .telemetry import (
    Observability,
    replay_observations,
    verify_langfuse,
    verify_spans,
)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Work with Demo trajectories and runs.")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("demo-trace", help="Print a synthetic trajectory as JSON.")
    validate = commands.add_parser(
        "validate-trace", help="Validate and summarize a trajectory."
    )
    validate.add_argument("source", help="A UTF-8 JSON file or - for standard input.")
    commands.add_parser("bootstrap", help="Apply migrations and the idempotent Demo seed.")
    commands.add_parser("list-questions", help="List seeded Demo questions and covered events.")
    run = commands.add_parser("run-demo", help="Stream one Demo run to completion.")
    run.add_argument("question_id")
    run.add_argument("--frames", action="store_true", help="Print every SSE frame.")
    show = commands.add_parser("show-trace", help="Fetch one persisted trajectory.")
    show.add_argument("trace_id")
    verify = commands.add_parser(
        "verify-spans",
        help="Poll Tempo for a run's spans, anchors and semantic span events.",
    )
    verify.add_argument("trace_id")
    langfuse = commands.add_parser(
        "verify-langfuse",
        help="Poll the Langfuse API for the trace and observations of one run.",
    )
    langfuse.add_argument("trace_id")
    commands.add_parser(
        "replay-observations",
        help="Push spooled OTLP batches to the collector and resolve them.",
    )
    experience = commands.add_parser(
        "build-experience", help="Append desensitized records to the experience corpus."
    )
    experience.add_argument("--limit", type=int, default=50)
    commands.add_parser("selfcheck", help="Run the deterministic in-memory acceptance checks.")
    args = parser.parse_args(argv)

    if args.command == "demo-trace":
        print(generate_demo_trace().model_dump_json(by_alias=True, indent=2))
        return 0

    if args.command == "validate-trace":
        return _validate_trace(args.source)

    if args.command == "selfcheck":
        report = _run(_selfcheck())
        return _echo(report, exit_code=0 if report["passed"] else 2)

    try:
        settings = Settings.from_env()
        store = build_store(settings)
    except (StoreUnavailable, OSError, ValueError) as error:
        print(f"Store unavailable: {error}", file=sys.stderr)
        return 2

    if args.command == "bootstrap":
        return _bootstrap(store)
    if args.command == "list-questions":
        return _echo(store.questions())
    if args.command == "show-trace":
        document = store.trace(args.trace_id)
        if document is None:
            print(f"trace {args.trace_id!r} not found", file=sys.stderr)
            return 2
        return _echo(document)
    if args.command == "verify-spans":
        document = store.trace(args.trace_id) or {}
        envelope = document.get("envelope") or {}
        anchors = [key for key in envelope if key.startswith("enterprise.")]
        events = sorted({event["name"] for event in document.get("events") or []})
        report = verify_spans(settings.tempo_url, args.trace_id, anchors, events)
        passed = bool(
            report["span_count"]
            and report["trace_id_matches"]
            and report["root_span"]
            and report["anchors_complete"]
            and report["events_complete"],
        )
        return _echo(report, exit_code=0 if passed else 2)
    if args.command == "verify-langfuse":
        if not settings.langfuse_configured():
            return _echo(
                {
                    "reachable": False,
                    "last_error": "缺少 LANGFUSE_HOST / LANGFUSE_PUBLIC_KEY / LANGFUSE_SECRET_KEY",
                },
                exit_code=2,
            )
        report = verify_langfuse(
            settings.langfuse_host,
            settings.langfuse_public_key,
            settings.langfuse_secret_key,
            args.trace_id,
        )
        passed = bool(
            report["trace_found"]
            and report["trace_id_matches"]
            and report["observation_count"],
        )
        return _echo(report, exit_code=0 if passed else 2)
    if args.command == "replay-observations":
        return _echo(replay_observations(store, settings.otel_endpoint))
    if args.command == "build-experience":
        return _echo(_build_experience(store, settings, args.limit))
    if args.command == "run-demo":
        harness = RunHarness(
            settings=settings,
            store=store,
            observability=Observability.install(
                enabled=settings.observability_enabled,
                endpoint=settings.otel_endpoint,
                service_name=settings.service_name,
                spool=store.spool_observation,
            ),
        )
        result = _run(harness.collect(args.question_id))
        if not args.frames:
            result["frames"] = [frame["name"] for frame in result["frames"]]
        return _echo(result, exit_code=0 if result["terminal"] == "done" else 2)
    return 2


def _validate_trace(source: str) -> int:
    try:
        document = (
            sys.stdin.read()
            if source == "-"
            else Path(source).read_text(encoding="utf-8")
        )
        summary = summarize_trace(document)
    except ValidationError as error:
        print(
            error.json(include_input=False, include_context=False, include_url=False),
            file=sys.stderr,
        )
        return 2
    except (OSError, UnicodeError) as error:
        print(f"Could not read trajectory: {error}", file=sys.stderr)
        return 2
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return 0


def _bootstrap(store: Any) -> int:
    bootstrap = getattr(store, "bootstrap", None)
    if bootstrap is None:
        return _echo({"backend": "memory", "note": "in-memory seed parsed from the versioned file"})
    return _echo(bootstrap())


def _build_experience(store: Any, settings: Settings, limit: int) -> dict[str, Any]:
    counts = append_experience(store, settings.experience_dir, limit=limit)
    records = read_experience(settings.experience_dir, limit=limit)
    return {
        **counts,
        "path": str(corpus_path(settings.experience_dir)),
        "leaks": scan_for_leaks(records),
        "redaction_sample": records[:1],
    }


def _echo(payload: Any, exit_code: int = 0) -> int:
    dump = payload if isinstance(payload, str) else json.loads(
        json.dumps(payload, default=_fallback, ensure_ascii=False),
    )
    print(json.dumps(dump, indent=2, ensure_ascii=False))
    return exit_code


def _fallback(value: Any) -> Any:
    if hasattr(value, "model_dump"):
        return value.model_dump()
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)


def _run(coroutine: Any) -> Any:
    return asyncio.run(coroutine)


async def _selfcheck() -> dict[str, Any]:
    """Exercise the whole interface against the in-memory adapter."""
    settings = dataclasses.replace(Settings.from_env(), store_backend="memory")
    store = build_store(settings)
    harness = RunHarness(
        settings=settings,
        store=store,
        observability=Observability.install(enabled=False, endpoint=settings.otel_endpoint, service_name=settings.service_name),
    )
    checks: dict[str, Any] = {}

    business = await harness.collect("q_east_2026_signed")
    names = [frame["name"] for frame in business["frames"]]
    events = [
        frame["data"]["name"]
        for frame in business["frames"]
        if frame["name"] == "semantic_event"
    ]
    checks["ordering"] = {
        "first": names[0],
        "last": names[-1],
        "terminal_unique": names[-1] in {"done", "run_error"}
        and not any(name in {"done", "run_error"} for name in names[:-1]),
        "trace_id": business["trace_id"],
        "events": events,
    }
    checks["answer_is_grounded"] = "2450" in json.dumps(business["frames"], ensure_ascii=False)

    coverage = await harness.collect("q_full_event_coverage")
    covered = {
        frame["data"]["name"]
        for frame in coverage["frames"]
        if frame["name"] == "semantic_event"
    }
    checks["event_coverage"] = {
        "missing": sorted(set(event_names()) - covered),
        "names": sorted(covered),
    }
    checks["violation_payload"] = [
        frame["data"]["payload"]
        for frame in coverage["frames"]
        if frame["name"] == "semantic_event"
        and frame["data"]["name"] == SemanticEventName.RULE_VIOLATION.value
    ]

    compared = await harness.collect("q_compare_2026_regions")
    coverage_events = [
        {"name": frame["data"]["name"], "payload": frame["data"]["payload"]}
        for frame in coverage["frames"]
        if frame["name"] == "semantic_event"
    ]
    checks["core_event_fields"] = _core_field_gaps(
        coverage_events
        + [
            {"name": frame["data"]["name"], "payload": frame["data"]["payload"]}
            for frame in compared["frames"]
            if frame["name"] == "semantic_event"
        ],
    )
    stored = store.trace(coverage["trace_id"]) or {}
    checks["projections"] = {
        "stream_equals_trajectory": stored.get("events") == coverage_events,
    }

    quarantine = await harness.collect("q_missing_anchor")
    checks["missing_anchor"] = {
        "terminal": quarantine["terminal"],
        "quarantined": [entry.reason for entry in store.quarantined()],
        "persisted_trace_readable": store.trace(quarantine["trace_id"] or "") is not None,
    }

    failure = await harness.collect("q_run_failure")
    checks["scripted_failure"] = {
        "terminal": failure["terminal"],
        "message": failure["frames"][-1]["data"].get("message"),
    }

    checks["stats"] = store.stats()
    checks["passed"] = bool(
        checks["ordering"]["first"] == "started"
        and checks["ordering"]["terminal_unique"]
        and not checks["event_coverage"]["missing"]
        and not checks["core_event_fields"]
        and checks["projections"]["stream_equals_trajectory"]
        and checks["violation_payload"][0]["auto_repaired"]
        and checks["missing_anchor"]["terminal"] == "run_error"
        and checks["missing_anchor"]["quarantined"]
        and not checks["missing_anchor"]["persisted_trace_readable"]
        and checks["scripted_failure"]["terminal"] == "run_error"
        and checks["answer_is_grounded"]
        and checks["violation_payload"]
    )
    return checks


def _core_field_gaps(events: list[dict[str, Any]]) -> dict[str, list[str]]:
    """§5.1 core fields missing from the streamed payloads, by event name."""
    gaps: dict[str, set[str]] = {}
    for event in events:
        gaps.setdefault(event["name"], set()).update(
            missing_core_fields(event["name"], event["payload"]),
        )
    return {
        name: sorted(missing)
        for name, missing in sorted(gaps.items())
        if missing
    }


if __name__ == "__main__":
    raise SystemExit(main())
