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
import time
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from .contracts import (
    SemanticEventName,
    TERMINAL_EVALUATION_STATUSES,
    event_names,
    missing_core_fields,
)
from .evaluation.assets import ANNOTATION_FIELDS, build_bundle, registered_apis
from .evaluation.ledger import (
    AppEvaluationLedger,
    EvalAnchorUnavailable,
    EvaluationWorkerLedger,
    InMemoryLedger,
    RollingBatchUnavailable,
    anchor_report,
    fixed_overlap,
    freeze_status,
    stored_oracle,
    isolation_probe,
    materialize,
    snapshot_state,
    sql_authorization_surface,
)
from .evaluation.replay import SnapshotData
from .evaluation.worker import STDDEV_DEFINITION, OracleUnavailable, ReplayWorker, rebuild_truth
from .experience import append_experience, corpus_path, read_experience, scan_for_leaks
from .experience_center import verify as experience_plane
from .harness import RunHarness
from .identity import authenticate, demo_credentials, mint
from .kernel.verify import verify_kernel
from .offline import summarize_trace
from .online import generate_demo_trace
from .runtime import Settings, clock_now, parse_clock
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
    validate = commands.add_parser("validate-trace", help="Validate and summarize a trajectory.")
    validate.add_argument("source", help="A UTF-8 JSON file or - for standard input.")
    commands.add_parser("bootstrap", help="Apply migrations and the idempotent Demo seed.")
    commands.add_parser(
        "ontology-bootstrap",
        help="Load the versioned ontology asset into the ontology schema (bootstrap identity).",
    )
    commands.add_parser(
        "ontology-verify",
        help="Replay the guard cases, role isolation, RLS, pool-identity and token proofs.",
    )
    commands.add_parser(
        "governance-bootstrap",
        help="Register the versioned Demo issues and drive each through the candidate state machine.",
    )
    commands.add_parser(
        "governance-verify",
        help="Read back state-machine, DSL-coverage, probe, isolation and rollback-residue proofs from PostgreSQL.",
    )
    governance_issue = commands.add_parser(
        "governance-issue",
        help="Create and drive one issue from a JSON spec shaped like docker/seed/governance-v1.json issues.",
    )
    governance_issue.add_argument("spec", help="A UTF-8 JSON file or - for standard input.")
    governance_probe = commands.add_parser(
        "governance-probe",
        help="Read-only semantic probe over a registered mapping (whitelisted columns, <=20 rows).",
    )
    governance_probe.add_argument("mapping_id")
    governance_probe.add_argument(
        "--filter",
        default="",
        help='Structured filter JSON, e.g. {"contract_status": {"in": ["SIGNED", "VOID"]}}.',
    )
    governance_probe.add_argument("--limit", type=int, default=20)
    governance_probe.add_argument("--tenant", default="T_ACME")
    governance_rollback = commands.add_parser(
        "governance-rollback",
        help="Roll back a published candidate issue (retire the whole candidate version).",
    )
    governance_rollback.add_argument("issue_id")
    governance_rollback.add_argument("--actor", default="demo-ops")
    governance_rollback.add_argument(
        "--reason",
        default="Manual rollback: candidate assets retired, the online read path is unchanged.",
    )
    commands.add_parser(
        "governance-triage",
        help="Link untriaged signal events to deterministic issues and drive them with the kind's seed proposals.",
    )
    commands.add_parser(
        "ontology-slices",
        help="Print the documented temporal slices, their answers and the expected diff.",
    )
    bench = commands.add_parser(
        "ontology-bench",
        help="Fixed version and slice: latency percentiles for the reader, HTTP and MCP faces.",
    )
    bench.add_argument("--samples", type=int, default=60)
    bench.add_argument("--concurrency", type=int, default=6)
    bench.add_argument("--http-base", default="", help="api base URL, e.g. http://api:8000")
    bench.add_argument("--mcp-base", default="", help="mcp base URL, e.g. http://mcp:8100")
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
    experience = commands.add_parser("build-experience", help="Append desensitized records to the experience corpus.")
    experience.add_argument("--limit", type=int, default=50)
    # 迭代 5：固定内核的离线证明，与经验漏斗的三个离线入口（发布 / 构建 / 复核）。
    kernel_verify = commands.add_parser(
        "kernel-verify",
        help="Prove the fixed kernel invariants: version binding, no widening, caliber pinning, reply blocking.",
    )
    kernel_verify.add_argument("--question", default="q_d05_cross_domain")
    kernel_verify.add_argument("--role", default="domain_analyst")
    commands.add_parser(
        "experience-bootstrap",
        help="Publish the versioned curated experience entries through the writer identity.",
    )
    experience_build = commands.add_parser(
        "experience-build",
        help="Run the Raw Trace → Episode → Pattern → Verified funnel over persisted traces.",
    )
    experience_build.add_argument("--limit", type=int, default=200)
    experience_verify = commands.add_parser(
        "experience-verify",
        help="Rebuild the funnel and assert the token ceiling, question floor, no-promotion-on-failure and scopes.",
    )
    experience_verify.add_argument("--limit", type=int, default=200)
    commands.add_parser(
        "evolution-bootstrap",
        help="Load the versioned evolution seed: GEPA pool, paired reports, gate runs, bundles and release rows.",
    )
    evolution_replay = commands.add_parser(
        "evolution-replay",
        help="Live paired replay of one candidate against the active baseline; records compatibility and alignments.",
    )
    evolution_replay.add_argument("--candidate", required=True)
    evolution_replay.add_argument("--questions", nargs="*", default=None)
    evolution_gate = commands.add_parser(
        "evolution-gate",
        help="Re-evaluate the two-tier deterministic gate for one candidate from stored evidence.",
    )
    evolution_gate.add_argument("--candidate", required=True)
    evolution_gate.add_argument(
        "--joint-run",
        default="",
        help="Counterfactual run id whose server-side joint evidence feeds the iteration-7 gate item.",
    )
    evolution_gate.add_argument("--write", action="store_true", help="Record the run and advance the candidate state machine.")
    commands.add_parser(
        "evolution-verify",
        help="Recompute GEPA fronts, gate item statuses and weight conservation, and diff against the seeded ledger.",
    )
    commands.add_parser(
        "counterfactual-bootstrap",
        help="Audit the versioned counterfactual seed and enqueue one run per preset case (writer identity only).",
    )
    counterfactual_run = commands.add_parser(
        "counterfactual-run",
        help="One-shot paired 2x2 replay of one preset case through the offline writer identity.",
    )
    counterfactual_run.add_argument("--case", required=True)
    counterfactual_run.add_argument("--idempotency-key", default="")
    counterfactual_drain = commands.add_parser(
        "counterfactual-drain",
        help="Claim queued counterfactual runs and execute them, then exit (iteration 8 owns durable scheduling).",
    )
    counterfactual_drain.add_argument("--limit", type=int, default=4)
    commands.add_parser(
        "counterfactual-verify",
        help="Green side (effects, bootstrap CIs, McNemar, attribution) plus the red side (rejection and rebinding).",
    )
    commands.add_parser(
        "scheduler-bootstrap",
        help="Load the versioned scheduler seed, the four-domain bank proof and the AGE verdict into the scheduler schema (writer identity only).",
    )
    scheduler_tick = commands.add_parser(
        "scheduler-tick",
        help="One supervisor tick: reclaim stale jobs, advance observed canaries, fire mixed triggers, claim the queue.",
    )
    scheduler_tick.add_argument(
        "--at",
        help="ISO-8601 instant to push the server-side simulated clock to (offline writer only; no HTTP path can do this).",
    )
    scheduler_tick.add_argument("--clock-only", action="store_true", help="Persist --at and leave execution to Temporal.")
    scheduler_tick.add_argument("--batch", type=int, default=8, help="Maximum queued jobs claimed by this tick.")
    commands.add_parser(
        "scheduler-verify",
        help="Replay the iteration 8 scenarios end to end: triggers, breaker, seven-role idempotency, the 1000+ bank, ROI promotion and the measured rollback.",
    )
    scheduler_worker = commands.add_parser(
        "scheduler-worker",
        help="Run the Temporal Evolution Supervisor worker.",
    )
    scheduler_worker.add_argument("--interval", type=float, default=5.0, help="Seconds between ticks.")
    scheduler_worker.add_argument("--max-ticks", type=int, default=0, help="Run N local diagnostic ticks; 0 starts the Temporal worker.")
    scheduler_worker.add_argument("--once", action="store_true", help="Run a single tick and exit.")
    commands.add_parser("selfcheck", help="Run the deterministic in-memory acceptance checks.")
    commands.add_parser(
        "eval-bootstrap",
        help="Materialize the frozen snapshot, the question bank and the authorized aggregates.",
    )
    commands.add_parser(
        "eval-credentials",
        help="Mint the Demo bearer credentials the evaluation page asks for.",
    )
    commands.add_parser("eval-verify", help="Verify snapshot fingerprint, read-only proof and role isolation.")
    freeze = commands.add_parser("eval-freeze", help="Report the rolling freeze windows for one clock reading.")
    freeze.add_argument("--at", help="ISO-8601 instant, e.g. 2026-12-12T00:00:00+00:00.")
    smoke = commands.add_parser("eval-smoke", help="Submit the smoke replay and wait for its report.")
    smoke.add_argument("--no-wait", action="store_true")
    full = commands.add_parser("eval-full", help="Submit the 554-question three-seed replay and wait.")
    full.add_argument("--no-wait", action="store_true")
    security = commands.add_parser("eval-security", help="Submit the security regression and wait.")
    security.add_argument("--no-wait", action="store_true")
    rolling = commands.add_parser(
        "eval-rolling",
        help="Submit the rolling batch replay under the injected clock and wait.",
    )
    rolling.add_argument("--no-wait", action="store_true")
    worker = commands.add_parser("eval-worker", help="Claim queued evaluation runs as the isolated worker role.")
    worker.add_argument("--once", action="store_true", help="Drain the queue and exit.")
    report = commands.add_parser("eval-report", help="Print one run's aggregate and eight-dimension baseline.")
    report.add_argument("run_id")
    report.add_argument("--role", default="evaluator", help="Demo role used to authorize the read.")
    commands.add_parser(
        "verify-eval",
        help="Grade the smoke set through the in-memory ledger, without PostgreSQL.",
    )
    args = parser.parse_args(argv)

    if args.command == "demo-trace":
        print(generate_demo_trace().model_dump_json(by_alias=True, indent=2))
        return 0

    if args.command == "validate-trace":
        return _validate_trace(args.source)

    if args.command == "selfcheck":
        report = _run(_selfcheck())
        return _echo(report, exit_code=0 if report["passed"] else 2)

    if args.command == "verify-eval":
        report = _verify_eval()
        return _echo(report, exit_code=0 if report["passed"] else 2)

    if args.command == "eval-credentials":
        return _echo(demo_credentials(Settings.from_env()))

    # 本体命令只需要连接串与资产，不需要工作台存储；放在建 store 之前，
    # 这样本体校验不会因工作台数据不可用而被连带拖垮。
    if args.command in {"ontology-bootstrap", "ontology-verify", "ontology-slices", "ontology-bench"}:
        return _ontology_command(args)

    if args.command in {
        "governance-bootstrap", "governance-verify",
        "governance-issue", "governance-probe", "governance-rollback", "governance-triage",
    }:
        return _governance_command(args)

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
    if args.command == "eval-bootstrap":
        return _echo(materialize(settings, build_bundle(settings)))
    if args.command == "eval-verify":
        return _eval_verify(settings)
    if args.command == "eval-freeze":
        moment = parse_clock(args.at) if args.at else clock_now(settings)
        return _echo(freeze_status(settings, moment))
    if args.command == "eval-report":
        return _eval_report(settings, args.run_id, args.role)
    if args.command in {"eval-smoke", "eval-full", "eval-security", "eval-rolling"}:
        option = {
            "eval-smoke": "opt-smoke",
            "eval-full": "opt-full-554",
            "eval-security": "opt-security",
            "eval-rolling": "opt-rolling",
        }[args.command]
        return _eval_submit(settings, option, wait=not args.no_wait)
    if args.command == "eval-worker":
        return _eval_worker(settings, once=args.once)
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
            report["trace_found"] and report["trace_id_matches"] and report["observation_count"],
        )
        return _echo(report, exit_code=0 if passed else 2)
    if args.command == "replay-observations":
        return _echo(replay_observations(store, settings.otel_endpoint))
    if args.command == "build-experience":
        return _echo(_build_experience(store, settings, args.limit))
    if args.command == "kernel-verify":
        report = verify_kernel(settings, store, question_id=args.question, role=args.role)
        return _echo(report, exit_code=0 if report["ok"] else 2)
    if args.command == "experience-bootstrap":
        return _echo(experience_plane.bootstrap(settings))
    if args.command == "experience-build":
        return _echo(experience_plane.build(settings, store, limit=args.limit))
    if args.command == "experience-verify":
        report = experience_plane.verify(settings, store, limit=args.limit)
        return _echo(report, exit_code=0 if report["ok"] else 2)
    if args.command in {"evolution-bootstrap", "evolution-replay", "evolution-gate", "evolution-verify"}:
        return _evolution_command(args, settings)
    if args.command in {"counterfactual-bootstrap", "counterfactual-run", "counterfactual-drain", "counterfactual-verify"}:
        return _counterfactual_command(args, settings)
    if args.command in {"scheduler-bootstrap", "scheduler-tick", "scheduler-verify", "scheduler-worker"}:
        return _scheduler_command(args, settings)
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
        document = sys.stdin.read() if source == "-" else Path(source).read_text(encoding="utf-8")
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
    report = dict(bootstrap())
    # 迭代 3：本体资产随同一次 bootstrap 装载，D01/D02 的入口命令不变，只是多出一段本体计数。
    settings = Settings.from_env()
    if settings.ontology_seed_file.exists():
        from .ontology import verify as ontology_verify

        report["ontology"] = ontology_verify.bootstrap(settings)
    if settings.governance_seed_file.exists():
        from .governance import verify as governance_verify

        report["governance"] = governance_verify.bootstrap(settings)
    # 迭代 5：经验面随同一次 bootstrap 落库，写入用离线进化身份，页面身份只读（见 0009）。
    if settings.experience_seed_file.exists():
        report["experience"] = experience_plane.bootstrap(settings)
    # 迭代 6：演化证据与版本中心定义随行种子装载；只在全新栈缺失时落账，重放幂等。
    if settings.evolution_seed_file.exists():
        from .evolution_center import bootstrap as evolution_plane

        try:
            report["evolution"] = evolution_plane.bootstrap(settings)
        except RuntimeError as error:  # 无 DATABASE_URL 的内存栈：种子随镜像走内存账本
            report["evolution"] = {"skipped": str(error)}
    return _echo(report)


def _active_baseline(settings: Settings) -> dict[str, Any] | None:
    """判定时刻的活跃稳定发布（release_id + harness_version）。

    门控与版本中心放行共用这一份口径：账本不可达返回 None，此时门控退回候选声明的
    基线版本核对，而不是凭空捏造一个"现役"。
    """
    from .release_center.ledger import make_ledger as make_release_ledger

    try:
        rows = make_release_ledger(settings).rows()
    except Exception:
        return None
    stable = next((row for row in rows if str(row.get("status") or "") == "stable"), None)
    if stable is None:
        return None
    return {
        "release_id": str(stable.get("id") or ""),
        "harness_version": str(stable.get("harness_version") or ""),
    }


def _scheduler_command(args: argparse.Namespace, settings: Settings) -> int:
    """迭代 8 调度命令面：执行权只在离线写身份，页面侧的 demo_release 对这些命令没有权限。

    ``-bootstrap``/``-tick``/``-worker`` 用 ``writer=True`` 取账本（缺
    ``ONTOLOGY_EVOLUTION_DATABASE_URL`` 即显式拒绝）。``-verify`` 有写凭据时同时核验 PG 幂等。
    模拟时钟只有 ``scheduler-tick --at`` 这一条离线推进入口：HTTP 请求体/查询串/请求头都带不进时刻。
    """
    from .release_center.contracts import ReleaseFailure
    from .scheduler import release as release_bridge
    from .scheduler import supervisor
    from .scheduler import trigger as clock_plane
    from .scheduler import verify as scheduler_selfcheck
    from .scheduler.contracts import SchedulerFailure
    from .scheduler.ledger import make_scheduler_ledger

    if not settings.scheduler_seed_file.exists():
        return _echo({"error": f"缺少版本化调度种子: {settings.scheduler_seed_file}"}, exit_code=2)

    if args.command == "scheduler-verify":
        try:
            if settings.evolution_database_url:
                with make_scheduler_ledger(settings, writer=True).tick_lock():
                    report = scheduler_selfcheck.verify(settings)
            else:
                report = scheduler_selfcheck.verify(settings)
        except (RuntimeError, OSError, ValueError, SchedulerFailure, ReleaseFailure) as error:
            return _echo({"error": str(getattr(error, "detail", error))}, exit_code=2)
        return _echo(report, exit_code=0 if report["ok"] else 2)

    try:
        ledger = make_scheduler_ledger(settings, writer=True)
        release_ledger = release_bridge.make_release_ledger(settings, offline=True)
        if args.command == "scheduler-bootstrap":
            moment, source = clock_plane.current_moment(settings, ledger)
            with ledger.tick_lock():
                report = supervisor.bootstrap(settings, ledger, moment=moment, release_ledger=release_ledger)
            return _echo({**report, "clock_source": source, "writer_identity": "demo_evolution"})
        if args.command == "scheduler-tick":
            with ledger.tick_lock():
                if args.clock_only and (not args.at or settings.demo_clock):
                    raise ValueError("--clock-only requires --at and an unset ONTOLOGY_DEMO_CLOCK")
                advanced = clock_plane.advance_clock(ledger, clock_plane.parse_clock(args.at)) if args.at else None
                if args.clock_only:
                    return _echo({"clock": advanced, "executed": False})
                result = supervisor.tick(
                    settings,
                    ledger,
                    worker="cli:scheduler-tick",
                    batch=args.batch,
                    release_ledger=release_ledger,
                )
            return _echo(
                {
                    "clock": {"advanced_to": advanced, "source": clock_plane.current_moment(settings, ledger)[1]},
                    **{key: result[key] for key in ("tick_at", "abandoned", "claimed", "triggers", "budget", "queue")},
                    "jobs": [
                        {
                            "job_id": report.get("job_id"),
                            "status": str((ledger.job(str(report.get("job_id") or "")) or {}).get("status") or ""),
                            "rounds": len(report.get("rounds") or []),
                            "release_actions": list(report.get("release_actions") or []),
                            "note": report.get("note") or report.get("waiting") or "",
                        }
                        for report in result["reports"]
                    ],
                }
            )
        ticks = 1 if args.once else args.max_ticks
        if ticks == 0:
            from .scheduler.temporal_worker import serve

            asyncio.run(serve(settings, ledger, interval=args.interval))
            return 0
        if ticks < 0:
            raise ValueError("--max-ticks must be non-negative")
        for index in range(ticks):
            if index:
                time.sleep(max(0.2, args.interval))
            with ledger.tick_lock():
                supervisor.tick(settings, ledger)
        state = ledger.budget()
        return _echo(
            {
                "ticks": ticks,
                "budget": {key: state[key] for key in ("tokens_spent", "ratio", "warning_active", "paused_regular")},
                "queue": {
                    "queued": len(ledger.jobs(status=("queued",), limit=200)),
                    "running": len(ledger.jobs(status=("running",), limit=200)),
                },
            }
        )
    except (RuntimeError, OSError, ValueError, LookupError, StoreUnavailable, SchedulerFailure, ReleaseFailure) as error:
        return _echo({"error": str(getattr(error, "detail", error))}, exit_code=2)


def _counterfactual_command(args: argparse.Namespace, settings: Settings) -> int:
    """迭代 7 离线命令面：受理/执行只认写身份，页面侧的 demo_release 对这些命令没有权限。

    ``counterfactual-run``/``-drain`` 用 ``writer=True`` 取账本（缺
    ``ONTOLOGY_EVOLUTION_DATABASE_URL`` 即显式拒绝），``-bootstrap``/``-verify`` 只做登记与复核。
    """
    from .counterfactual import bootstrap as counterfactual_plane
    from .counterfactual import verify as counterfactual_selfcheck
    from .counterfactual.contracts import CounterfactualFailure, projection_for
    from .counterfactual.engine import drain_queue, run_once_case
    from .counterfactual.joint import stable_baseline
    from .counterfactual.ledger import make_counterfactual_ledger
    from .release_center.ledger import make_ledger as make_release_ledger

    if not settings.counterfactual_seed_file.exists():
        return _echo({"error": f"缺少版本化反事实种子: {settings.counterfactual_seed_file}"}, exit_code=2)

    if args.command == "counterfactual-bootstrap":
        try:
            return _echo(counterfactual_plane.bootstrap(settings))
        except (RuntimeError, OSError, ValueError, CounterfactualFailure) as error:
            return _echo({"error": str(getattr(error, "detail", error))}, exit_code=2)

    if args.command == "counterfactual-verify":
        try:
            report = counterfactual_selfcheck.verify(settings)
        except (RuntimeError, OSError, ValueError, CounterfactualFailure) as error:
            return _echo({"error": str(getattr(error, "detail", error))}, exit_code=2)
        # 两段缺一不可：上一段在**同进程**里真跑四格并演练红侧拒绝；这一段复核账本里已落账的
        # 运行行——库侧的报告是否仍绑定当前活跃基线与实际快照内容（跨进程、跨重启的复验）。
        try:
            stored = counterfactual_plane.verify(settings)
        except (RuntimeError, OSError, ValueError, CounterfactualFailure) as error:
            return _echo(
                {**report, "ok": False, "stored_ledger": {"error": str(getattr(error, "detail", error))}},
                exit_code=2,
            )
        report = {
            **report,
            "ok": bool(report["ok"]) and bool(stored["ok"]),
            "stored_ledger": stored,
        }
        return _echo(report, exit_code=0 if report["ok"] else 2)

    writer = args.command in {"counterfactual-run", "counterfactual-drain"}
    try:
        ledger = make_counterfactual_ledger(settings, writer=writer)
        baseline = stable_baseline(make_release_ledger(settings).rows())
        store = build_store(settings)
        if args.command == "counterfactual-run":
            row = _run(
                run_once_case(
                    settings,
                    ledger,
                    args.case,
                    store=store,
                    subject=f"cli:{args.case}",
                    idempotency_key=args.idempotency_key,
                    active_baseline=baseline,
                )
            )
            return _echo({"accepted": row.get("id"), "gate": (row.get("gate") or {}).get("status"), "detail": projection_for(row).model_dump()})
        done = _run(drain_queue(settings, ledger, store=store, active_baseline=baseline, limit=args.limit))
        return _echo(
            {
                "drained": len(done),
                "runs": [
                    {
                        "id": row.get("id"),
                        "case_id": row.get("case_id"),
                        "status": row.get("status"),
                        "gate": (row.get("gate") or {}).get("status"),
                        "effects": row.get("effects"),
                    }
                    for row in done
                ],
            }
        )
    except (RuntimeError, OSError, ValueError, LookupError, StoreUnavailable, CounterfactualFailure) as error:
        return _echo({"error": str(getattr(error, "detail", error))}, exit_code=2)


def _evolution_command(args: argparse.Namespace, settings: Settings) -> int:
    """迭代 6 离线命令面：写侧凭据只在写命令时申请，库层权限由 0011/0013 迁移约束。"""
    from .evolution_center import bootstrap as evolution_plane
    from .evolution_center.contracts import EvolutionFailure
    from .evolution_center.gate import DeterministicReleaseGate, GateInputs, thresholds_from_document
    from .evolution_center.ledger import load_evolution_seed, make_ledger
    from .evolution_center.replay import replay_candidate

    if not settings.evolution_seed_file.exists():
        return _echo({"error": f"缺少版本化演化种子: {settings.evolution_seed_file}"}, exit_code=2)

    if args.command == "evolution-bootstrap":
        try:
            return _echo(evolution_plane.bootstrap(settings))
        except (RuntimeError, OSError, EvolutionFailure) as error:
            return _echo({"error": str(getattr(error, "detail", error))}, exit_code=2)

    if args.command == "evolution-verify":
        try:
            report = evolution_plane.verify(settings)
        except (RuntimeError, OSError, EvolutionFailure) as error:
            return _echo({"error": str(getattr(error, "detail", error))}, exit_code=2)
        return _echo(report, exit_code=0 if report["ok"] else 2)

    try:
        # 只有真正落账的命令才申请离线写凭据（T06 三轮阻塞 2）：只读门控从在线身份也能跑，
        # 写命令则在缺少 ONTOLOGY_EVOLUTION_DATABASE_URL 时由 make_ledger 显式拒绝。
        ledger = make_ledger(settings, writer=args.command == "evolution-replay" or bool(args.write))
        seed = load_evolution_seed(settings)
        if args.command == "evolution-replay":
            result = _run(replay_candidate(settings, ledger, seed, args.candidate, questions=args.questions))
            return _echo(result, exit_code=0 if result["compatibility"]["all_passed"] else 2)
        candidate = ledger.candidate(args.candidate)
        if candidate is None:
            return _echo({"error": f"候选 {args.candidate} 不在账本内"}, exit_code=2)
        thresholds = thresholds_from_document(seed.raw)
        # 迭代 7 联合证据按 run id 显式接入：门控只认账本里投影出的服务端结论，
        # 页面/请求体没有字段可代填（种子候选不声明联合运行，故 D06 复算仍为 not_run）。
        joint = None
        joint_problems: list[str] = []
        if getattr(args, "joint_run", ""):
            from .counterfactual.engine import detail_for
            from .counterfactual.joint import snapshot_content_digest, verify_joint_evidence
            from .counterfactual.ledger import make_counterfactual_ledger

            cf_ledger = make_counterfactual_ledger(settings)
            cf_row = cf_ledger.run(args.joint_run)
            if cf_row is None:
                return _echo({"error": f"反事实运行 {args.joint_run} 不在账本内"}, exit_code=2)
            joint = detail_for(cf_row).get("gate")
            # 门控不重放旧结论：按判定时刻的库内侧写报告、活跃发布与冻结内容重新复核这份证据的绑定。
            evidence = dict(cf_row.get("joint") or {})
            reports = {
                str(item.get("cell") or item.get("side")): dict(item)
                for item in cf_ledger.cell_reports(args.joint_run)
            }
            content = snapshot_content_digest(
                build_store(settings),
                str((evidence.get("snapshot") or {}).get("data_snapshot") or ""),
            )
            joint_problems = verify_joint_evidence(
                evidence,
                reports=reports,
                active_baseline=_active_baseline(settings),
                snapshot_content=content,
            )
        live_compat = ((candidate.get("actual") or {}).get("live_replay") or {}).get("compatibility")
        inputs = GateInputs(
            candidate=candidate,
            reports=ledger.reports_for(args.candidate),
            thresholds=thresholds,
            asset_texts=evolution_plane.patch_asset_texts(settings, candidate),
            compatibility=live_compat or candidate.get("compatibility") or {},
            # 判定时刻的活跃稳定发布：旧报告按退役基线重跑一律不再放行；
            # 实况复验落账后 non_regression 核对取实测值（见 gate._verify_prediction）。
            active_baseline=_active_baseline(settings),
            live_replay=candidate.get("actual") if (candidate.get("actual") or {}).get("status") == "live-replay-verified" else None,
            joint=joint,
            joint_problems=joint_problems,
        )
        outcome = DeterministicReleaseGate(thresholds).evaluate(inputs)
        run = {"id": f"gate_{args.candidate}_live", "candidate_id": args.candidate, **outcome.as_row()}
        if args.write:
            advanced = ledger.record_gate_run(args.candidate, run)
            run["candidate_status"] = advanced.get("status")
        return _echo(run, exit_code=0 if outcome.status == "pass" else 2)
    except (EvolutionFailure, RuntimeError, OSError) as error:
        return _echo({"error": str(getattr(error, "detail", error))}, exit_code=2)


def _ontology_command(args: argparse.Namespace) -> int:
    from .ontology import verify as ontology_verify

    settings = Settings.from_env()
    try:
        if args.command == "ontology-bootstrap":
            report = ontology_verify.bootstrap(settings)
            passed = report["release_bundle_registered"] and report["concept_identity_mismatches"] == 0
        elif args.command == "ontology-verify":
            report = ontology_verify.verify(settings)
            passed = bool(report["passed"])
        elif args.command == "ontology-slices":
            report = ontology_verify.slices(settings)
            diff = report["expected_diff"]
            passed = bool(
                diff["all_slices_repeatable"]
                and diff["conflicts_only_in_B"]
                and diff["C_lags_the_new_caliber"]
                and diff["rules_added_in_B"]
            )
        else:
            report = ontology_verify.bench(
                settings,
                samples=args.samples,
                concurrency=args.concurrency,
                http_base=args.http_base,
                mcp_base=args.mcp_base,
            )
            passed = bool(report["passed"])
    except (RuntimeError, OSError, ValueError) as error:
        return _echo({"error": str(error), "command": args.command}, exit_code=2)
    return _echo(report, exit_code=0 if passed else 2)


def _issue_view(record: Any) -> dict[str, Any]:
    return {
        "id": record.id,
        "state": record.state,
        "tier": record.tier,
        "revision": record.revision,
        "attempts": record.attempts,
        "candidate_ver": record.candidate_ver,
        "patch_ops": [op["op"] for op in record.patch],
        "transitions": [t["state"] for t in record.transitions],
        "impact": record.impact,
        "evaluation": [{"level": r["level"], "passed": r["passed"], "summary": r["summary"]} for r in record.evaluation],
        "approval": record.approval,
    }


def _governance_command(args: argparse.Namespace) -> int:
    """治理面命令同样只需要连接串与种子，不触碰工作台存储。"""
    from .governance.contracts import GovernanceFailure
    from .governance import probe as probe_mod
    from .governance.verify import bootstrap as governance_bootstrap

    settings = Settings.from_env()
    try:
        if args.command == "governance-bootstrap":
            report = governance_bootstrap(settings)
            passed = bool(report["passed"])
        elif args.command == "governance-verify":
            from .governance.verify import verify as governance_verify

            report = governance_verify(settings)
            passed = bool(report["passed"])
        else:
            from .governance.engine import GovernanceEngine
            from .governance.ledger import PostgresGovernanceLedger
            from .ontology.http import make_reader

            ledger = PostgresGovernanceLedger(
                settings.governance_database_url, clock=lambda: clock_now(settings)
            )
            engine = GovernanceEngine(ledger=ledger, settings=settings, reader=make_reader(settings))
            if args.command == "governance-issue":
                raw = sys.stdin.read() if args.spec == "-" else Path(args.spec).read_text(encoding="utf-8")
                spec = json.loads(raw)
                issue_id = spec["id"]
                if ledger.fetch(issue_id) is None:
                    ledger.create_issue(
                        id=issue_id,
                        tenant_id=spec.get("tenant_id", "T_ACME"),
                        business_domain=spec["domain"],
                        title=spec["title"],
                        reason=spec["reason"],
                        source=spec.get("source", "manual"),
                        governance_tier=spec.get("tier", "L1"),
                        budget=spec.get("budget", 2),
                        owner_binding=spec.get("owner_binding", ""),
                        base_version=spec.get("base_version", "O_demo"),
                        evidence_refs=spec.get("evidence_refs", []),
                        expected_improvements=spec.get("expected_improvements", []),
                    )
                record = engine.drive_to_decision(issue_id, meta={"proposals": spec.get("proposals", [])})
                report = _issue_view(record)
                passed = record.state != "DETECTED"
            elif args.command == "governance-probe":
                registry = ledger.fixtures("probe_sources")
                source = probe_mod.registration_for(registry, args.mapping_id)
                report = probe_mod.verify_semantic_probe(
                    settings.probe_database_url,
                    source,
                    tenant_id=args.tenant,
                    sample_filter=json.loads(args.filter) if args.filter else None,
                    limit=args.limit,
                )
                passed = True
            elif args.command == "governance-triage":
                from .governance import triage as triage_mod
                from .governance.verify import load_document

                linked = []
                for event in ledger.unlinked_signal_events():
                    issue_id = triage_mod.ensure_issue_for_event(ledger, event)
                    if issue_id:
                        linked.append({"event": event["event_id"], "issue": issue_id})
                templates: dict[str, list[dict[str, Any]]] = {}
                for issue in load_document(settings)["issues"]:
                    if issue["source"] in triage_mod.SIGNAL_KINDS and issue.get("proposals"):
                        templates.setdefault(issue["source"], issue["proposals"])
                driven = []
                for record in ledger.queue():
                    if not record.id.startswith(triage_mod.TRIAGE_ID_PREFIX) or record.state != "DETECTED":
                        continue
                    kind = record.id[len(triage_mod.TRIAGE_ID_PREFIX):].rsplit("_", 1)[0]
                    proposals = templates.get(kind, [])
                    if not proposals:
                        driven.append({"issue": record.id, "state": record.state, "note": "无同类提案模板，保持 DETECTED"})
                        continue
                    settled = engine.drive_to_decision(record.id, meta={"proposals": proposals})
                    driven.append({"issue": record.id, "state": settled.state})
                report = {"linked_events": linked, "triage_issues": driven}
                passed = True
            else:
                record = engine.rollback(args.issue_id, actor=args.actor, reason=args.reason)
                report = _issue_view(record)
                passed = record.state == "ROLLED_BACK"
    except (RuntimeError, OSError, ValueError, json.JSONDecodeError, GovernanceFailure) as error:
        return _echo({"error": str(error), "command": args.command}, exit_code=2)
    return _echo(report, exit_code=0 if passed else 2)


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
    dump = (
        payload
        if isinstance(payload, str)
        else json.loads(
            json.dumps(payload, default=_fallback, ensure_ascii=False),
        )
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


def _worker_report_line(report: dict[str, Any]) -> dict[str, Any]:
    """One drained run prints its authorized aggregate, or the reason it never produced one."""
    return report["summary"] if report["status"] == "succeeded" else report


async def _selfcheck() -> dict[str, Any]:
    """Exercise the whole interface against the in-memory adapter."""
    settings = dataclasses.replace(Settings.from_env(), store_backend="memory")
    store = build_store(settings)
    harness = RunHarness(
        settings=settings,
        store=store,
        observability=Observability.install(
            enabled=False, endpoint=settings.otel_endpoint, service_name=settings.service_name
        ),
    )
    checks: dict[str, Any] = {}

    business = await harness.collect("q_east_2026_signed")
    names = [frame["name"] for frame in business["frames"]]
    events = [frame["data"]["name"] for frame in business["frames"] if frame["name"] == "semantic_event"]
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
    covered = {frame["data"]["name"] for frame in coverage["frames"] if frame["name"] == "semantic_event"}
    checks["event_coverage"] = {
        "missing": sorted(set(event_names()) - covered),
        "names": sorted(covered),
    }
    checks["violation_payload"] = [
        frame["data"]["payload"]
        for frame in coverage["frames"]
        if frame["name"] == "semantic_event" and frame["data"]["name"] == SemanticEventName.RULE_VIOLATION.value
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
    checks["evolution_release"] = _d06_selfcheck(settings)
    checks["counterfactual"] = _d07_selfcheck(settings)
    checks["scheduler"] = _d08_selfcheck(settings)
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
        and checks["evolution_release"]["ok"]
        and checks["counterfactual"]["ok"]
        and checks["scheduler"]["ok"]
    )
    return checks


class _FixedDraw:
    """rng 桩：pick_canary 只需要 .random()，固定值让灰度命中成为可断言的确定事件。"""

    def __init__(self, value: float) -> None:
        self._value = value

    def random(self) -> float:
        return self._value


def _seed_release_ledger(seed: Any) -> Any:
    """带证据三件套种子的内存发布账本：放行绑定判定与 Compose Postgres 同一数据源。"""
    import copy

    from .release_center.ledger import InMemoryReleaseLedger

    return InMemoryReleaseLedger(
        release_rows=copy.deepcopy(seed.releases),
        candidates=copy.deepcopy(seed.candidates),
        gate_runs=copy.deepcopy(seed.gate_runs),
        reports=copy.deepcopy(seed.reports),
        bundles=copy.deepcopy(seed.bundles),
    )


def _d06_selfcheck(settings: Settings) -> dict[str, Any]:
    """迭代 6 离线面的内存自检：门控可复算、投影合规、权重原子守恒、路由确定、对齐可判。

    全部落在种子重建的内存账本上：自检可无限次重跑而不改共享库里的运行时权重，
    Postgres 读写路径的边界由容器内 curl 验收覆盖。
    """
    from .evolution_center.alignment import align_trajectory
    from .evolution_center.bootstrap import patch_asset_texts
    from .evolution_center.contracts import projection_for
    from .evolution_center.gate import DeterministicReleaseGate, GateInputs, thresholds_from_document
    from .evolution_center.ledger import InMemoryEvolutionLedger, load_evolution_seed
    from .evolution_center.pareto import pareto_front, pool_for_domain, validate_merge
    from .harness import load_release_assets
    from .release_center.contracts import (
        DecisionRequest,
        ReleaseConflict,
        ReleaseForbidden,
        RolloutRequest,
    )
    from .release_center.routing import pick_canary, route_release

    out: dict[str, Any] = {}
    try:
        seed = load_evolution_seed(settings)
    except (OSError, ValueError) as error:
        return {"ok": False, "error": str(error)}

    # 1) v2 候选资产树按声明版本装配，清单自报 H_iter6。
    try:
        assets = load_release_assets(
            settings,
            {"id": "R_iter6", "assets_dir": "docker/harness/v2", "assets_version": "harness-assets-v2", "anchors": {}},
        )
        out["assets_v2"] = {
            "ok": assets.manifest.get("harness_assets_version") == "harness-assets-v2"
            and (assets.manifest.get("bundle_bindings") or {}).get("R_iter6", {}).get("harness_version") == "H_iter6",
            "harness_version": (assets.manifest.get("bundle_bindings") or {}).get("R_iter6", {}).get("harness_version"),
        }
    except Exception as error:  # noqa: BLE001 —— 自检要报告装配失败而不是中断
        out["assets_v2"] = {"ok": False, "error": f"{type(error).__name__}: {error}"}

    # 2) 门控重放：pass / 预测被证伪 / 证据缺失 blocked 三类判定逐条目可复算。
    ledger = InMemoryEvolutionLedger.from_seed(seed, writer=True)
    thresholds = thresholds_from_document(seed.raw)
    stable_row = next((row for row in seed.releases if str(row.get("status")) == "stable"), None)
    active_baseline = (
        {"release_id": str(stable_row["id"]), "harness_version": str(stable_row.get("harness_version") or "")}
        if stable_row else None
    )
    verdicts: dict[str, bool] = {}
    for cid, expect in (("C_evo6_ops_recall", "pass"), ("C_evo6_no_gain", "reject"), ("C_evo6_missing_blind", "reject")):
        candidate = ledger.candidate(cid)
        inputs = GateInputs(
            candidate=candidate,
            reports=ledger.reports_for(cid),
            thresholds=thresholds,
            asset_texts=patch_asset_texts(settings, candidate),
            compatibility=candidate.get("compatibility") or {},
            active_baseline=active_baseline,
        )
        outcome = DeterministicReleaseGate(thresholds).evaluate(inputs)
        statuses = {row["id"]: row["status"] for row in outcome.items}
        ok = outcome.status == expect and bool(statuses)
        if cid == "C_evo6_missing_blind":
            # 证据缺口在入口收紧：11 条逐项 blocked，联合交互不再单独判 not_run。
            ok = ok and all(status == "blocked" for status in statuses.values())
        else:
            ok = ok and statuses.get("joint_interaction") == "not_run"
            if cid == "C_evo6_no_gain":
                ok = ok and statuses.get("target_gain_ci") == "fail" and statuses.get("no_test_leakage") == "pass"
        verdicts[cid] = bool(ok)
    out["gate_reproducible"] = {"ok": all(verdicts.values()), "verdicts": verdicts}

    # 3) 共享契约投影：11 条门控、双域前沿、合并谱系都在响应结构里。
    projected = projection_for(ledger.candidate("C_evo6_merged"))
    out["projection"] = {
        "ok": len(projected.gates) == 11
        and sorted(projected.pareto.domains) == ["contract_ops", "hr_org"]
        and len(projected.pareto.lineage.get("parents") or []) == 2
        and projected.release_bundle_id == "R_iter6",
        "gate_items": len(projected.gates),
        "domains": sorted(projected.pareto.domains),
    }

    # 4) 发布账本写路径：越权 403、L3 终批、幂等重放、同键异体与陈旧修订 409、权重守恒。
    rl = _seed_release_ledger(seed)
    approve = DecisionRequest(decision="approve", expected_revision=3, reason="自检：L3 权威属主终批。")
    flow: dict[str, Any] = {}
    try:
        rl.decide("R_iter6hr", approve, actor={"subject": "u_release", "role": "release_manager", "label": "发布经理"},
                  roles=["release_manager"], idempotency_key="sc-hr-forbidden")
        flow["forbidden"] = False
    except ReleaseForbidden:
        flow["forbidden"] = True
    except ReleaseConflict:
        flow["forbidden"] = False
    _, replayed = rl.decide("R_iter6hr", approve, actor={"subject": "u_owner", "role": "authoritative_owner", "label": "权威属主"},
                            roles=["authoritative_owner"], idempotency_key="sc-hr-approve")
    _, replayed_again = rl.decide("R_iter6hr", approve, actor={"subject": "u_owner", "role": "authoritative_owner", "label": "权威属主"},
                                  roles=["authoritative_owner"], idempotency_key="sc-hr-approve")
    flow["approved_and_idempotent"] = bool((not replayed) and replayed_again)
    try:
        rl.decide("R_iter6hr", DecisionRequest(decision="approve", expected_revision=3, reason="自检：同键换体必须冲突。"),
                  actor={"subject": "u_owner", "role": "authoritative_owner", "label": "权威属主"},
                  roles=["authoritative_owner"], idempotency_key="sc-hr-approve")
        flow["key_conflict"] = False
    except ReleaseConflict:
        flow["key_conflict"] = True
    try:
        rl.decide("R_iter6hr", DecisionRequest(decision="reject", expected_revision=3, reason="自检：陈旧修订号必须冲突。"),
                  actor={"subject": "u_owner", "role": "authoritative_owner", "label": "权威属主"},
                  roles=["authoritative_owner"], idempotency_key="sc-hr-stale")
        flow["stale_revision"] = False
    except ReleaseConflict:
        flow["stale_revision"] = True
    rl.rollout("R_iter6", RolloutRequest(weight_percent=100, expected_revision=8, reason="自检：全量放量收敛为 stable。"),
               actor={"subject": "u_release", "role": "release_manager", "label": "发布经理"},
               roles=["release_manager"], idempotency_key="sc-rollout-100")
    rows = {row["id"]: row for row in rl.rows()}
    total = sum(int(row["weight_percent"]) for row in rows.values() if row["status"] in ("stable", "canary"))
    flow["conservation"] = (
        rows["R_iter6"]["status"] == "stable" and int(rows["R_iter6"]["weight_percent"]) == 100
        and rows["R_iter5"]["status"] == "retired" and int(rows["R_iter5"]["weight_percent"]) == 0
        and total == 100 and rows["R_iter6"]["revision"] == 9 and rows["R_iter5"]["revision"] == 13
    )
    flow["ok"] = bool(
        flow["forbidden"] and flow["approved_and_idempotent"] and flow["key_conflict"]
        and flow["stale_revision"] and flow["conservation"]
    )
    out["release_flow"] = flow

    # 4b) 同源绑定负例：门控证据一变（删报告 / 候选被拒 / 基线换代），批准与上调即 409，
    #     且投影与 allowed_actions 同步翻负；否决/回退不受阻挡。异身份重放同键必须 403。
    from .release_center.grants import allowed_actions as _allowed_actions

    bind = _seed_release_ledger(seed)
    binding: dict[str, Any] = {}

    def _owner_approve(ledger_obj, release_id, key, rev, reason="自检：同源批准。"):
        return ledger_obj.decide(
            release_id,
            DecisionRequest(decision="approve", expected_revision=rev, reason=reason),
            actor={"subject": "u_owner", "role": "authoritative_owner", "label": "权威属主"},
            roles=["authoritative_owner"],
            idempotency_key=key,
        )

    # 种子证据新鲜时 L3 权威属主可批准（绑定行不再靠"兼容旧定义"放行）。
    _owner_approve(bind, "R_iter6hr", "sc-bind-ok", 3)
    binding["fresh_approve"] = bind.get("R_iter6hr")["status"] == "approved"
    # 删除门控引用的盲测报告 → 上调流量 409，降权回退仍放行。
    bind.reports = [r for r in bind.reports if r["id"] != "rep_C_evo6_merged_blind"]
    try:
        bind.rollout("R_iter6", RolloutRequest(weight_percent=40, expected_revision=8, reason="自检：证据塌了还上调。"),
                     actor={"subject": "u_release", "role": "release_manager", "label": "发布经理"},
                     roles=["release_manager"], idempotency_key="sc-bind-rollout")
        binding["increase_blocked"] = False
    except ReleaseConflict:
        binding["increase_blocked"] = True
    view = bind.binding(bind.get("R_iter6"))
    binding["projection_blocked"] = view["status"] == "blocked" and bool(view["reasons"])
    binding["actions_suppress_approve"] = "approve" not in _allowed_actions(
        {"status": "gated", "weight_percent": 0, "risk_tier": "L3", "candidate_id": "C_evo6_merged"},
        ["authoritative_owner"], view,
    ) and "reject" in _allowed_actions({"status": "gated", "weight_percent": 0, "risk_tier": "L2"}, ["security_reviewer"], view)
    # 同 ID 偷换报告内容（二轮验收复现路径）：报告不删、ID 不换，只改 document 字段——
    # 门控 pass 行登记的指纹与当前内容不符，投影与上调必须一起翻负，恢复内容即恢复放行。
    swapped = _seed_release_ledger(seed)
    for row in swapped.reports:
        if row["id"] == "rep_C_evo6_merged_core":
            row["snapshot_version"] = "D_demo"
    swap_view = swapped.binding(swapped.get("R_iter6"))
    binding["content_swap_blocked"] = (
        swap_view["status"] == "blocked"
        and any("同 ID 报告内容已变更" in reason for reason in swap_view["reasons"])
    )
    try:
        swapped.rollout("R_iter6", RolloutRequest(weight_percent=20, expected_revision=8, reason="自检：证据被偷换还放量。"),
                        actor={"subject": "u_release", "role": "release_manager", "label": "发布经理"},
                        roles=["release_manager"], idempotency_key="sc-swap-rollout")
        binding["content_swap_rollout_409"] = False
    except ReleaseConflict:
        binding["content_swap_rollout_409"] = True
    for row in swapped.reports:
        if row["id"] == "rep_C_evo6_merged_core":
            row["snapshot_version"] = "D_iter5"
    binding["content_swap_restored"] = swapped.binding(swapped.get("R_iter6"))["status"] == "pass"
    # 候选被拒后批准被挡；否决路径对未绑定候选依旧常开。
    denied = _seed_release_ledger(seed)
    denied.candidates = [{**row, "status": "rejected"} if row["id"] == "C_evo6_hr_caliber" else row for row in denied.candidates]
    try:
        _owner_approve(denied, "R_iter6hr", "sc-denied", 3)
        binding["rejected_candidate_blocked"] = False
    except ReleaseConflict:
        binding["rejected_candidate_blocked"] = True
    # 现役基线换代（stable 行 harness 刷新）→ 旧配对报告不作数。
    stale = _seed_release_ledger(seed)
    stale.release_rows[0]["harness_version"] = "H_newer"
    try:
        _owner_approve(stale, "R_iter6hr", "sc-stale-base", 3)
        binding["stale_baseline_blocked"] = False
    except ReleaseConflict:
        binding["stale_baseline_blocked"] = True
    # 异身份重放同一 Idempotency-Key：403 且不返回有效结果。
    cross = _seed_release_ledger(seed)
    _owner_approve(cross, "R_iter6hr", "sc-cross", 3)
    try:
        cross.decide("R_iter6hr", DecisionRequest(decision="approve", expected_revision=3, reason="自检：异身份重放。"),
                     actor={"subject": "u_release", "role": "release_manager", "label": "发布经理"},
                     roles=["release_manager"], idempotency_key="sc-cross")
        binding["cross_actor_replay"] = False
    except ReleaseForbidden:
        binding["cross_actor_replay"] = True
    # 同身份合法重放依旧可用（不因收紧误伤合法路径）。
    _, replayed_ok = cross.decide("R_iter6hr", DecisionRequest(decision="approve", expected_revision=3, reason="自检：同源批准。"),
                                  actor={"subject": "u_owner", "role": "authoritative_owner", "label": "权威属主"},
                                  roles=["authoritative_owner"], idempotency_key="sc-cross")
    binding["same_actor_replay"] = bool(replayed_ok)
    binding["ok"] = all(bool(value) for value in binding.values())
    out["evidence_binding"] = binding

    # 4c) 实况重跑的结构性前提：矩阵覆盖两域且题目登记在活跃基线发布包上。
    try:
        from .evolution_center.replay import LIVE_MATRIX

        harness_questions = {
            row["id"]: row for row in json.loads(
                (settings.evolution_seed_file.parent / "harness-v1.json").read_text(encoding="utf-8")
            ).get("questions", [])
        }
        domains = {str(row.get("domain") or "") for row in LIVE_MATRIX}
        binding_matrix_ok = (
            domains == {"contract_ops", "hr_org"}
            and all(harness_questions.get(str(row["question_id"]), {}).get("bundle_id") == "R_iter5" for row in LIVE_MATRIX)
        )
    except ModuleNotFoundError:
        binding_matrix_ok = True  # 无 agentscope 的裸环境：容器自检内执行完整校验
    out["replay_matrix"] = {"ok": bool(binding_matrix_ok)}

    # 5) 灰度路由：登记题确定命中、未登记题永不命中、账本异常静默降级；路由只在启动解析一次。
    fresh = _seed_release_ledger(seed)
    eligible = pick_canary(fresh.rows(), "q_d05_hr_headcount", rng=_FixedDraw(0.05))
    missed = pick_canary(fresh.rows(), "q_d05_hr_headcount", rng=_FixedDraw(0.5))
    ineligible = pick_canary(fresh.rows(), "q_east_2026_signed", rng=_FixedDraw(0.0))
    degraded = route_release(object(), "q_d05_hr_headcount", rng=_FixedDraw(0.0))
    out["canary_routing"] = {
        "ok": bool(eligible) and eligible["id"] == "R_iter6" and missed is None and ineligible is None and degraded is None,
        "hit": (eligible or {}).get("id"),
    }

    # 5b) 生效全量：R_iter6 全量晋升后，登记题不再静默服务退役基线；未登记与同源题不变。
    promoted = route_release(rl, "q_d05_hr_headcount", rng=_FixedDraw(0.5), serving_bundle="R_iter5")
    unlisted = route_release(rl, "q_d05_temporal", rng=_FixedDraw(0.0), serving_bundle="R_iter5")
    same_source = route_release(rl, "q_d05_hr_headcount", rng=_FixedDraw(0.5), serving_bundle="R_iter6")
    out["effective_stable"] = {
        "ok": bool(promoted) and promoted["id"] == "R_iter6" and unlisted is None and same_source is None,
        "promoted_to": (promoted or {}).get("id"),
    }

    # 5c) 服务端租户映射与运行面 role_scopes 同口径（发布/演化面 403 先于任何账本读取）。
    from .experience_center.grants import publishing_tenant as _publishing_tenant
    from .identity import DEMO_ROLE_TENANTS

    harness_scopes = json.loads(
        (settings.evolution_seed_file.parent / "harness-v1.json").read_text(encoding="utf-8")
    ).get("role_scopes") or []
    mismatched = [
        scope["role"] for scope in harness_scopes
        if DEMO_ROLE_TENANTS.get(str(scope["role"])) != str(scope.get("tenant") or "")
    ]
    out["tenant_map"] = {
        "ok": not mismatched and DEMO_ROLE_TENANTS.get("release_manager") == _publishing_tenant(settings)
        and DEMO_ROLE_TENANTS.get("tenant_b_operator") == "T_BRIDGE",
        "mismatched": mismatched,
    }

    # 6) Reference Alignment：实况缺 answer_verified 的最早偏离落在 verification；补齐后无偏离。
    reference = seed.references["q_d05_caliber_block"]
    events = [
        {"name": "agent.plan_created", "payload": {"goal": "复盘"}},
        {"name": "ontology.browse", "payload": {"matched_terms": ["term:metric:contract_amount"]}},
        {"name": "ontology.rule_applied", "payload": {"constraint_id": "rule:demo_signed_contracts"}},
        {"name": "harness.answer_blocked", "payload": {"check_id": "caliber-compliance-v1"}},
    ]
    deviating = align_trajectory("C_evo6_missing_blind", "q_d05_caliber_block", "trc_sc_dev", events, reference, seed=20261211)
    clean = align_trajectory(
        "C_evo6_missing_blind", "q_d05_caliber_block", "trc_sc_clean",
        events + [{"name": "harness.answer_verified", "payload": {"check_id": "caliber-compliance-v1"}}],
        reference, seed=20261211,
    )
    out["alignment"] = {
        "ok": bool(deviating["diverged"]) and deviating["stage"] == "verification"
        and deviating["responsible_component"] == "verification" and deviating["id"].endswith("_seed20261211_dev")
        and not clean["diverged"] and clean["responsible_component"] is None,
        "diverged_stage": deviating["stage"],
    }

    # 7) GEPA 谱系与前沿：合并声明合法、两域各有非支配成员、无增益候选被前沿复算证伪。
    merged_row = next(row for row in seed.candidates if row["id"] == "C_evo6_merged")
    merge_errors = validate_merge(merged_row["lineage"], [row["candidate_id"] for row in seed.pool],
                                  {"ontology_retrieval", "tool_selection", "reasoning_strategy", "verification", "domain_skills"})
    front_ops = pareto_front(pool_for_domain(seed.pool, "contract_ops"))
    front_hr = pareto_front(pool_for_domain(seed.pool, "hr_org"))
    out["gepa"] = {
        "ok": not merge_errors and len(front_ops) >= 2 and len(front_hr) >= 2,
        "merge_errors": merge_errors,
        "front_contract_ops": front_ops,
        "front_hr_org": front_hr,
    }

    out["ok"] = all(
        bool(section.get("ok") if isinstance(section, dict) else section)
        for section in out.values()
        if section is not None
    )
    return out


def _d07_selfcheck(settings: Settings) -> dict[str, Any]:
    """迭代 7 的轻量结构自检：素材、投影、写侧凭据与受理幂等，全在内存种子上跑。

    四格真跑与红侧拒绝属于 ``counterfactual-verify``（要跑内核，分钟级）；这里只把
    "不需要执行就能证伪"的部分钉进 selfcheck，保证每次 selfcheck 都覆盖 D07 的接口边界。
    """
    from .counterfactual.contracts import (
        CounterfactualRunRequest,
        LedgerUnavailable,
        RunConflict,
        RunForbidden,
    )
    from .counterfactual.engine import detail_for
    from .counterfactual.ledger import (
        PUBLIC_CASE_FIELDS,
        audit_seed,
        load_counterfactual_seed,
        make_counterfactual_ledger,
        public_case_row,
    )

    out: dict[str, Any] = {}
    try:
        seed = load_counterfactual_seed(settings)
    except (OSError, ValueError) as error:
        return {"ok": False, "error": str(error)}

    problems = audit_seed(seed)
    kinds = sorted({str(case.get("preset_kind") or "") for case in seed.cases})
    out["seed"] = {
        "ok": not problems and len(kinds) == 3,
        "problems": problems[:6],
        "cases": [str(case["id"]) for case in seed.cases],
        "presets": kinds,
        "seed_version": seed.version,
    }

    # 案例公开投影只出四个字段：判分素材（题面答案/Oracle 指令/期望根因层）没有出口。
    sample = {**dict(seed.cases[0]), "questions": [{"truth": {"x": 1}}]}
    stripped = public_case_row(sample)
    leaked = sorted(set(stripped) - set(PUBLIC_CASE_FIELDS))
    out["case_projection"] = {"ok": not leaked, "fields": sorted(stripped), "leaked": leaked}

    # 受理模型只认 case_id：多带门控结论/标准答案字段即 422，而不是被静默忽略。
    accepted = CounterfactualRunRequest.model_validate({"case_id": "CF-onto-caliber"})
    try:
        CounterfactualRunRequest.model_validate({"case_id": "X", "gate": "pass", "truth": {"a": 1}})
        forged = "未拒绝"
    except Exception:  # noqa: BLE001 - pydantic ValidationError 即期望结果
        forged = ""
    out["request_surface"] = {"ok": accepted.case_id == "CF-onto-caliber" and not forged, "forged": forged}

    writer = make_counterfactual_ledger(settings, writer=True)
    row, _created = writer.create_run("CF-onto-caliber", idempotency_key="selfcheck-d07", subject="selfcheck")
    again, created_again = writer.create_run("CF-onto-caliber", idempotency_key="selfcheck-d07", subject="selfcheck")
    other_case = next(
        (str(case["id"]) for case in seed.cases if str(case["id"]) != "CF-onto-caliber"),
        "CF-not-registered",
    )
    try:
        writer.create_run(other_case, idempotency_key="selfcheck-d07", subject="selfcheck")
        cross_case_ok = False
    except RunConflict:
        cross_case_ok = True
    # 换签名身份复用同一把键：403 且不回吐对方的受理单——复用只属于按下键的那个人。
    try:
        stolen = writer.create_run("CF-onto-caliber", idempotency_key="selfcheck-d07", subject="another-subject")
        cross_subject_ok, stolen_id = False, str(stolen.get("id"))
    except RunForbidden:
        cross_subject_ok, stolen_id = True, ""
    untouched = str((writer.by_idempotency("selfcheck-d07") or {}).get("id")) == str(row.get("id"))
    out["idempotency"] = {
        "ok": not created_again and str(row.get("id")) == str(again.get("id")) and cross_case_ok and cross_subject_ok and untouched and not stolen_id,
        "run_id": row.get("id"),
        "reuse_same_row": str(row.get("id")) == str(again.get("id")),
        "cross_case_rejected": cross_case_ok,
        "cross_subject_rejected": cross_subject_ok,
        "foreign_receipt_kept": untouched and not stolen_id,
    }

    readonly = make_counterfactual_ledger(settings, writer=False)
    refused: list[str] = []
    for label, call in (
        ("transition", lambda: readonly.transition("cfr-x", "running")),
        ("record_cell_report", lambda: readonly.record_cell_report("cfr-x", {"id": "r1", "cell": "A"})),
        ("claim_next", lambda: readonly.claim_next(worker="online")),
    ):
        try:
            call()
        except LedgerUnavailable:
            # 只认身份护栏抛出的错误：连接故障同样会让调用"失败"，但那证不出一条边界。
            refused.append(label)
    # 受理面（投 case_id）与评测写面（状态推进 / 落报告）分离：在线身份只有前者。
    can_accept = bool(getattr(readonly, "submit", False)) and not bool(getattr(readonly, "writer", False))
    empty = detail_for(dict(row))
    out["read_only_identity"] = {
        "ok": len(refused) == 3 and can_accept and empty["matrix"] == [] and bool(empty["notes"]),
        "refused_writes": refused,
        "accept_plane_only": can_accept,
        "empty_detail_notes": empty["notes"],
    }

    out["ok"] = all(
        bool(section.get("ok") if isinstance(section, dict) else section)
        for section in out.values()
        if section is not None
    )
    return out


def _d08_selfcheck(settings: Settings) -> dict[str, Any]:
    """迭代 8 的轻量结构自检：种子、阈值、题库证明、单轮幂等、时钟边界、发布同源与接口面，全在内存种子上跑。

    端到端剧本（触发 → 熔断 → 双 Owner 签批 → 灰度 → 晋升 → 5 分钟内实测回滚）属于
    ``scheduler-verify``；这里只钉"不跑完整剧本也能证伪"的部分，让每次 selfcheck 都覆盖 D08 边界。
    """
    from .identity import AUTHORITATIVE_OWNER, RELEASE_MANAGER
    from dataclasses import replace
    from datetime import timedelta

    from .scheduler import contracts as sched
    from .scheduler import eval_assets
    from .scheduler import release as release_bridge
    from .scheduler import supervisor
    from .scheduler import trigger as sched_clock
    from .scheduler.contracts import SchedulerConflict, SchedulerForbidden, SchedulerInvalid, TriggerRequest
    from .scheduler.http import router as scheduler_router
    from .scheduler.ledger import InMemorySchedulerLedger, replay_guard
    from .scheduler.seed import audit_seed, load_scheduler_seed

    out: dict[str, Any] = {}
    try:
        seed = load_scheduler_seed(settings)
    except (OSError, ValueError) as error:
        return {"ok": False, "error": str(error)}

    problems = audit_seed(seed)
    roles = [str(row.get("role") or "") for row in seed.role_contracts]
    authority = dict(seed.authority or {})
    out["seed"] = {
        "ok": not problems and roles == list(sched.SUPERVISOR_ROLES) and len(roles) == 7 and authority.get("external_live_data") is False,
        "problems": problems[:6],
        "seed_version": seed.version,
        "roles": roles,
        "deterministic_roles": list(sched.DETERMINISTIC_ROLES),
        "domains": sorted({str(row.get("domain") or "") for row in seed.domain_daily}),
        "data_origin": authority.get("data_origin"),
        "writer_role": authority.get("offline_writer_role"),
        "reader_role": authority.get("online_reader_role"),
    }

    boundaries = {
        "drop_at_4.9": sched.high_priority_due(event_type="accuracy_drop", accuracy_drop_pp=4.9)["due"],
        "drop_at_5.0": sched.high_priority_due(event_type="accuracy_drop", accuracy_drop_pp=5.0)["due"],
        "drop_at_5.01": sched.high_priority_due(event_type="accuracy_drop", accuracy_drop_pp=5.01)["due"],
        "ddl_change": sched.high_priority_due(event_type="ddl_change", accuracy_drop_pp=None)["due"],
        "rounds_at_7": sched.rounds_exhausted(7),
        "rounds_at_8": sched.rounds_exhausted(8),
        "budget_at_warn": sched.budget_state(int(sched.MONTHLY_TOKEN_LIMIT * 0.8))["warning_active"],
        "budget_at_pause": sched.budget_state(sched.MONTHLY_TOKEN_LIMIT)["paused_regular"],
        "budget_at_pause_keeps_emergency": sched.budget_state(sched.MONTHLY_TOKEN_LIMIT)["emergency_still_allowed"],
    }
    out["thresholds"] = {
        "ok": boundaries == {
            "drop_at_4.9": False,
            "drop_at_5.0": False,
            "drop_at_5.01": True,
            "ddl_change": True,
            "rounds_at_7": False,
            "rounds_at_8": True,
            "budget_at_warn": True,
            "budget_at_pause": True,
            "budget_at_pause_keeps_emergency": True,
        }
        and sched.MAX_ROUNDS == 8
        and sched.CANARY_WEIGHT_PERCENT == 10
        and sched.CANARY_OBSERVE_HOURS == 24
        and len(set(sched.BUSINESS_DOMAINS)) == 4
        and sorted(sched.DOMAIN_LABELS.get(domain, "") for domain in sched.BUSINESS_DOMAINS)
        == sorted(["经营360", "营销360", "员工360", "物360"]),
        "values": {
            "trajectory_threshold": sched.TRAJECTORY_THRESHOLD,
            "days_threshold": sched.DAYS_THRESHOLD,
            "accuracy_drop_pp": sched.ACCURACY_DROP_PP_THRESHOLD,
            "max_rounds": sched.MAX_ROUNDS,
            "canary_weight_percent": sched.CANARY_WEIGHT_PERCENT,
            "canary_observe_hours": sched.CANARY_OBSERVE_HOURS,
            "monthly_token_limit": sched.MONTHLY_TOKEN_LIMIT,
            "round_token_cost": sched.ROUND_TOKEN_COST,
            "l4_operators": list(sched.L4_OPERATORS),
            "l4_max_nodes": sched.L4_MAX_NODES,
        },
        "boundaries": boundaries,
    }

    proof = eval_assets.bank_proof(settings)
    contract_gaps = eval_assets.matches_seed_contract(proof, dict(seed.question_bank))
    out["question_bank"] = {
        "ok": bool(proof["meets_thousand"])
        and int(proof["total_questions"]) >= 1000
        and sorted(proof["domains"]) == sorted(sched.BUSINESS_DOMAINS)
        and int(proof["overlap_with_fixed_or_blind"] or 0) == 0
        and int(proof["duplicate_prompts"] or 0) == 0
        and bool(proof["rerun_stable"])
        and not contract_gaps,
        "total": int(proof["total_questions"]),
        "per_domain": {domain: int(row["questions"]) for domain, row in proof["domains"].items()},
        "multi_hop": int(proof["complex_multi_hop"]),
        "max_hops": int(proof["max_hops"]),
        "overlap_with_d02": int(proof["overlap_with_fixed_or_blind"] or 0),
        "d02_id_leak": int(proof["d02_id_namespace_leak"] or 0),
        "duplicates": int(proof["duplicate_prompts"] or 0),
        "rerunnable_seeds": list(proof["rerunnable_seeds"] or []),
        "seed_claim_gaps": list(contract_gaps)[:6],
    }

    ledger = InMemorySchedulerLedger.from_seed(seed, writer=True)
    release_ledger = release_bridge.make_release_ledger(settings, offline=True)
    boot = supervisor.bootstrap(settings, ledger, moment=sched_clock.current_moment(settings, ledger)[0], release_ledger=release_ledger)
    moment = sched_clock.current_moment(settings, ledger)[0]
    job, _replayed = ledger.accept_trigger(
        TriggerRequest(kind="regular_batch"),
        actor={"subject": "demo-authoritative-owner", "role": AUTHORITATIVE_OWNER, "label": "selfcheck", "tenant": "T_ACME"},
        roles=[AUTHORITATIVE_OWNER],
        idempotency_key="selfcheck:d08-round",
        moment=moment,
    )
    job_id = str(job["id"])
    snapshot = ledger.job_row(job_id) or {}
    first = supervisor.run_round(settings, ledger, snapshot, worker="selfcheck-A", moment=moment, release_ledger=release_ledger)
    steps_before = len(ledger._read_steps(job_id))
    charges_before = len(ledger.charges(job_id))
    again = supervisor.run_round(settings, ledger, snapshot, worker="selfcheck-A", moment=moment, release_ledger=release_ledger)
    out["seven_role_round"] = {
        "ok": [item["role"] for item in first["trail"]] == list(sched.SUPERVISOR_ROLES)
        and all(item["status"] == "done" for item in first["trail"])
        and bool(first["charged"])
        and not again["charged"]
        and int(again["tokens_charged"]) == 0
        and sorted(again["replayed_roles"]) == sorted(sched.SUPERVISOR_ROLES)
        and len(ledger._read_steps(job_id)) == steps_before
        and len(ledger.charges(job_id)) == charges_before,
        "trail": [(item["role"], item["status"], item["attempt"], item["replayed"]) for item in first["trail"]],
        "replay_charged": bool(again["charged"]),
        "replay_tokens": int(again["tokens_charged"]),
        "steps_before": steps_before,
        "steps_after": len(ledger._read_steps(job_id)),
        "charges_before": charges_before,
        "charges_after": len(ledger.charges(job_id)),
        "bootstrapped_at": boot.get("bootstrapped_at"),
    }

    fields = {
        "triggers": sorted(sched.TriggerRequest.model_fields),
        "approve": sorted(sched.ApproveRequest.model_fields),
        "rollback": sorted(sched.RollbackRequest.model_fields),
    }
    smugglable = {"at", "now", "moment", "clock", "weight_percent", "tokens_spent", "tokens", "role", "roles", "subject", "tenant", "actor"}
    leaks = {name: sorted(set(keys) & smugglable) for name, keys in fields.items()}
    online = InMemorySchedulerLedger.from_seed(seed, writer=False)
    refused: list[str] = []
    for label, call in (
        ("claim_next", lambda: online.claim_next(worker="api", moment=moment)),
        ("advance_clock", lambda: sched_clock.advance_clock(online, moment + timedelta(days=9))),
        ("write_budget", lambda: online.write_settings({"budget": {"tokens_spent": 0}}, moment=moment)),
        ("charge_round", lambda: online.charge_round(job_id, round_idx=0, idempotency_key="selfcheck-x", tokens=1, moment=moment)),
    ):
        try:
            call()
        except SchedulerForbidden:
            refused.append(label)
    env_settings = replace(Settings.from_env(), demo_clock="2026-12-25T00:00:00+00:00")
    env_moment, env_source = sched_clock.current_moment(env_settings, online)
    out["clock_and_identity_boundary"] = {
        "ok": not any(leaks.values()) and len(refused) == 4 and env_source == "env:ONTOLOGY_DEMO_CLOCK" and env_moment.isoformat().startswith("2026-12-25"),
        "model_fields": fields,
        "smugglable_leaks": leaks,
        "online_writes_refused": refused,
        "clock_source": env_source,
    }

    versions = release_bridge.versions_projection(settings, ledger, roles=[RELEASE_MANAGER], release_ledger=release_ledger)
    rows = release_ledger.rows()
    stable = next((row for row in rows if str(row.get("status") or "") == "stable"), None)
    probe_question = str(dict(versions["routing"]).get("question_id") or "")
    out["version_single_source"] = {
        "ok": "release_center.ledger" in str(versions.get("source") or "")
        and str(versions["active_release_id"] or "") == str((stable or {}).get("id") or "")
        and int(versions["weights_sum_percent"]) <= 100
        and bool(dict(versions["routing"]).get("serving_release_id"))
        and versions["routing"] == release_bridge.routing_view(rows, probe_question)
        and sorted(versions["rollback"]["roles"]) == sorted(sched.ROLLBACK_ROLES),
        "active_release_id": versions["active_release_id"],
        "canary_release_id": versions["canary_release_id"],
        "weights_sum_percent": int(versions["weights_sum_percent"]),
        "routing": versions["routing"],
        "rollback_policy": {key: versions["rollback"][key] for key in ("sla_seconds", "roles", "target_release_id")},
        "rollback_allowed": [row["release_id"] for row in versions["versions"] if row["can_rollback"]],
    }

    routes = {(tuple(sorted(route.methods or [])), str(route.path)) for route in scheduler_router.routes}
    expected = {
        (("GET",), "/api/scheduler/jobs"),
        (("GET",), "/api/scheduler/jobs/{job_id}"),
        (("POST",), "/api/scheduler/jobs/{job_id}/approve"),
        (("GET",), "/api/scheduler/overview"),
        (("POST",), "/api/scheduler/rollback"),
        (("POST",), "/api/scheduler/triggers"),
        (("GET",), "/api/scheduler/versions"),
        (("POST",), "/api/scheduler/versions/{release_id}/rollback"),
    }
    out["http_surface"] = {
        "ok": routes == expected,
        "routes": sorted(list(pair) for pair in routes),
        "missing": sorted(list(pair) for pair in expected - routes),
        "unexpected": sorted(list(pair) for pair in routes - expected),
    }

    replay_errors: dict[str, str] = {}
    for label, call, expected_error in (
        ("missing_key", lambda: replay_guard(None), SchedulerInvalid),
        ("same_key_other_body", lambda: ledger.accept_trigger(
            TriggerRequest(kind="high_priority_event", event_type="ddl_change", domain="asset"),
            actor={"subject": "demo-authoritative-owner", "role": AUTHORITATIVE_OWNER, "label": "selfcheck", "tenant": "T_ACME"},
            roles=[AUTHORITATIVE_OWNER],
            idempotency_key="selfcheck:d08-round",
            moment=moment,
        ), SchedulerConflict),
        ("other_actor_same_key", lambda: ledger.accept_trigger(
            TriggerRequest(kind="regular_batch"),
            actor={"subject": "demo-release-manager", "role": RELEASE_MANAGER, "label": "selfcheck", "tenant": "T_ACME"},
            roles=[RELEASE_MANAGER],
            idempotency_key="selfcheck:d08-round",
            moment=moment,
        ), SchedulerForbidden),
    ):
        try:
            call()
            replay_errors[label] = "未拒绝"
        except expected_error as error:
            replay_errors[label] = f"{type(error).__name__}"
        except Exception as error:  # noqa: BLE001 - 错得不对同样要留证据
            replay_errors[label] = f"unexpected {type(error).__name__}"
    same_body, replayed = ledger.accept_trigger(
        TriggerRequest(kind="regular_batch"),
        actor={"subject": "demo-authoritative-owner", "role": AUTHORITATIVE_OWNER, "label": "selfcheck", "tenant": "T_ACME"},
        roles=[AUTHORITATIVE_OWNER],
        idempotency_key="selfcheck:d08-round",
        moment=moment,
    )
    out["accept_idempotency"] = {
        "ok": replayed and str(same_body["id"]) == job_id and all(error != "未拒绝" for error in replay_errors.values()) and not any(error.startswith("unexpected") for error in replay_errors.values()),
        "verdicts": replay_errors,
        "same_row_replayed": bool(replayed),
        "job_rows": len(ledger.jobs(limit=200)),
    }

    out["ok"] = all(
        bool(section.get("ok") if isinstance(section, dict) else section)
        for section in out.values()
        if section is not None
    )
    return out


EVAL_TIMEOUT_SECONDS = 1800.0
EVAL_POLL_SECONDS = 2.0


def _eval_identity(settings: Settings, role: str) -> Any:
    """The CLI walks the same credential path as the page: token in, roles out."""
    identity = authenticate(settings, f"Bearer {mint(settings, role)}")
    if identity is None:
        raise ValueError(f"无法为角色 {role} 生成有效凭证")
    return identity


def _eval_submit(settings: Settings, option_id: str, *, wait: bool) -> int:
    identity = _eval_identity(settings, "evaluator")
    ledger = AppEvaluationLedger(settings=settings)
    option = ledger.option(option_id)
    if option is None:
        print(f"option {option_id!r} not materialized", file=sys.stderr)
        return 2
    if not identity.may(option["allowed_roles"]):
        print(f"role {identity.role} may not start {option_id}", file=sys.stderr)
        return 2
    try:
        run = ledger.submit(option, [identity.role], identity.subject)
    except (EvalAnchorUnavailable, RollingBatchUnavailable) as error:
        print(f"{type(error).__name__}: {error}", file=sys.stderr)
        return 2
    if not wait:
        return _echo(run)
    deadline = time.monotonic() + EVAL_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        row = ledger.run(run["id"], [identity.role], identity.subject)
        if row and row["status"] in TERMINAL_EVALUATION_STATUSES:
            return _echo(row, exit_code=0 if row["status"] == "succeeded" else 2)
        time.sleep(EVAL_POLL_SECONDS)
    return _echo({"id": run["id"], "status": "timeout"}, exit_code=2)


def _eval_worker(settings: Settings, *, once: bool) -> int:
    """Isolated worker entrypoint: it is the only identity that advances run state."""
    ledger = EvaluationWorkerLedger(settings=settings)
    worker = ReplayWorker(settings, ledger)
    failed = 0
    try:
        recovered = ledger.abandon_stale()
        print(json.dumps({"abandoned_stale_runs": recovered}, ensure_ascii=False), flush=True)
        if once:
            for report in _run(worker.drain(idle_ticks=2)):
                failed += int(report["status"] != "succeeded")
                _echo(_worker_report_line(report))
            return 2 if failed else 0
        while True:
            report = _run(worker.claim_once())
            if report is None:
                time.sleep(1.0)
                continue
            failed += int(report["status"] != "succeeded")
            _echo(_worker_report_line(report))
    finally:
        worker.close()


def _eval_verify(settings: Settings) -> int:
    snapshot = snapshot_state(settings)
    isolation = isolation_probe(settings)
    surface = sql_authorization_surface(settings)
    guarded = {
        "evaluation.question",
        "evaluation.run_item",
        "evaluation.replay_trace",
        "snapshot.metric_fact",
        "update_run_status",
        "delete_run",
    }
    # 授权输入必须只有 bootstrap／worker 能写：页面身份改得动冻结窗口或入口目录，
    # 就等于把授权边界交给被授权的一方，与会话级时钟是同一类缺陷。
    policy_inputs = {
        "rewrite_evaluation_option",
        "rewrite_eval_dataset_version",
        "rewrite_eval_freeze_window",
    }
    # demo_evolution 不再持有任何数据库报告面：冻结判定只在可信服务端发生。
    guarded_by_role = {
        "demo_app": guarded | policy_inputs,
        "demo_evolution": guarded | {"app.evaluation_run", "app.eval_metric_baseline", "app.eval_freeze_window"},
    }
    leaks = [
        f"{role}.{table}"
        for role, probes in isolation.items()
        for table, verdict in probes.items()
        if table in guarded_by_role.get(role, guarded) and verdict in {"READABLE", "WRITABLE"}
    ]
    overlap = fixed_overlap(settings)
    anchors = anchor_report(settings)
    evolution = isolation.get("demo_evolution", {})
    base_denied = str(evolution.get("app.evaluation_run", "")).startswith("DENIED")
    report_faces = ("app.evaluation_run", "app.eval_metric_baseline", "app.eval_freeze_window")
    report_denied = not surface["freeze_gate_in_sql"] and all(
        str(evolution.get(face, "")).startswith("DENIED") for face in report_faces
    )
    passed = bool(
        snapshot["fingerprint_matches"]
        and snapshot["read_only"]["denied"]
        and snapshot["question_counts"].get("core") == 200
        and snapshot["question_counts"].get("dev") == 200
        and snapshot["question_counts"].get("blind") == 154
        and snapshot["question_counts"].get("security", 0) >= 100
        and not leaks
        and not any(count for count in overlap["overlap"].values())
        and base_denied
        and report_denied
        and anchors["registration_coherent"]
        and anchors["all_runs_aligned"]
    )
    return _echo(
        {
            "snapshot": snapshot,
            "isolation": isolation,
            "isolation_leaks": leaks,
            "overlap": overlap,
            "anchors": anchors,
            "sql_authorization_surface": surface,
            "evolution_base_denied": base_denied,
            "evolution_report_denied": report_denied,
            "passed": passed,
        },
        exit_code=0 if passed else 2,
    )


def _eval_report(settings: Settings, run_id: str, role: str) -> int:
    identity = _eval_identity(settings, role)
    ledger = AppEvaluationLedger(settings=settings)
    row = ledger.run(run_id, [identity.role], identity.subject)
    if row is None:
        print(f"run {run_id!r} not readable for role {role}", file=sys.stderr)
        return 2
    return _echo({"run": row, "baseline": ledger.baselines(run_id)})


def _verify_eval() -> dict[str, Any]:
    """Grades the smoke and security sets through the in-memory ledger: no database required."""
    settings = Settings.from_env()
    asset = build_bundle(settings)
    ledger = InMemoryLedger(asset=asset)
    identity = _eval_identity(settings, "evaluator")
    for option_id in ("opt-smoke", "opt-security"):
        ledger.submit(ledger.option(option_id), [identity.role], identity.subject)
    data = SnapshotData(
        facts=asset.facts,
        terms=asset.terms,
        mappings=asset.mappings,
        constraints=asset.constraints,
        identities=asset.identities,
        scope_blocks=asset.scope_blocks,
    )
    rebuilt = 0
    rebuild_errors: list[str] = []
    for row in asset.questions:
        try:
            rebuilt += int(rebuild_truth(data, row) is not None)
        except OracleUnavailable as error:
            rebuild_errors.append(f"{row['question_id']}: {error}")
    reports = _run(ReplayWorker(settings, ledger).drain(idle_ticks=1))
    by_set = {report["set_key"]: report for report in reports}
    smoke = by_set.get("smoke") or {}
    security = by_set.get("security") or {}
    expected_truths = sum(1 for row in asset.questions if row["oracle"]["kind"] != "policy")
    annotations_missing = [
        row["question_id"] for row in asset.questions if any(not row.get(name) for name in ANNOTATION_FIELDS)
    ]
    counts = asset.counts()
    overlaps = asset.fixed_overlaps()
    dimensions = {row["dimension"] for row in (smoke.get("baseline") or [])}
    checks = {
        "counts": counts,
        "fixed_total": counts["core"] + counts["dev"] + counts["blind"],
        "fixed_overlaps": {key: value for key, value in overlaps.items() if value},
        "versions": {
            "dataset_version": asset.dataset_version,
            "generator_version": asset.generator_version,
            "snapshot_id": asset.snapshot_id,
            "evaluation_version": asset.evaluation_version,
            "model_version": asset.model_version,
            "seed": asset.seed,
            "dataset_hash": asset.dataset_hash,
        },
        "registered_apis": [row["name"] for row in registered_apis()],
        "smoke_items": smoke.get("items", 0),
        "smoke_status": smoke.get("status"),
        "security_status": security.get("status"),
        "security_redline": (security.get("summary") or {}).get("security_redline"),
        "dimensions": sorted(dimensions),
        "untested": sorted({item for row in (smoke.get("baseline") or []) for item in row["untested_items"]}),
        "rebuilt_truths": rebuilt,
        "expected_truths": expected_truths,
        "rebuild_errors": rebuild_errors[:5],
        "annotations_missing": annotations_missing[:5],
        "truth_preview_stored": any("truth_preview" in stored_oracle(row["oracle"]) for row in asset.questions),
        "stddev_definition": (smoke.get("summary") or {}).get("stddev_definition") == STDDEV_DEFINITION,
    }
    checks["passed"] = bool(
        checks["fixed_total"] == 554
        and not checks["fixed_overlaps"]
        and counts["security"] >= 100
        and counts["rolling"] >= 36
        and smoke.get("items") == counts["smoke"]
        and checks["smoke_status"] == "succeeded"
        and checks["security_status"] == "succeeded"
        and checks["security_redline"] == "pass"
        and len(dimensions) == 8
        and rebuilt == expected_truths
        and not checks["rebuild_errors"]
        and not checks["annotations_missing"]
        and not checks["truth_preview_stored"]
        and checks["stddev_definition"]
        and len(ledger.items) == counts["smoke"] + counts["security"]
        and len(ledger.traces) == len(ledger.items)
        and all(row["run_id"] for row in ledger.traces)
    )
    return checks


def _core_field_gaps(events: list[dict[str, Any]]) -> dict[str, list[str]]:
    """§5.1 core fields missing from the streamed payloads, by event name."""
    gaps: dict[str, set[str]] = {}
    for event in events:
        gaps.setdefault(event["name"], set()).update(
            missing_core_fields(event["name"], event["payload"]),
        )
    return {name: sorted(missing) for name, missing in sorted(gaps.items()) if missing}


if __name__ == "__main__":
    raise SystemExit(main())
