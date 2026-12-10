"""Observability seam: one OTLP/JSON serializer used for live export and replay.

The interface a caller needs is small — :func:`new_trace_id`,
:class:`Observability`, :func:`record_span_event`, :func:`verify_spans`,
:func:`verify_langfuse` and :func:`replay_observations` — but it hides several
constraints that would otherwise leak into the run flow:

* the trajectory ``trace_id`` *is* the OTel 128-bit trace id, so a stored
  trajectory can be looked up in Tempo and Langfuse without a side index;
* every span in a run carries the release-bundle anchors, added by
  :class:`AnchorSpanProcessor` from a context variable rather than by each
  call site;
* semantic events reach the collector through :func:`record_span_event`, so the
  stream, the trajectory and the span share one payload source;
* export never raises.  A failed batch is spooled as the same OTLP/JSON
  document that live export would have sent, so :func:`replay_observations`
  replays it verbatim once the collector is reachable again.
"""

from __future__ import annotations

import base64
import binascii
import json
import random
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any, Callable, Iterator, Sequence

from opentelemetry import context as context_api
from opentelemetry import trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import ReadableSpan, SpanProcessor, TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExporter, SpanExportResult
from opentelemetry.trace import (
    NonRecordingSpan,
    SpanContext,
    TraceFlags,
)

ROOT_SPAN_NAME = "enterprise.agent.run"
TRACE_TIMEOUT_MS = 3000
EXPORT_TIMEOUT_SECONDS = 3.0
_HEX_TRACE_ID = re.compile(r"[0-9a-fA-F]{32}")
_PRIMITIVE = (str, bool, int, float)

_SPAN_KIND = {
    trace.SpanKind.INTERNAL: 1,
    trace.SpanKind.SERVER: 2,
    trace.SpanKind.CLIENT: 3,
    trace.SpanKind.PRODUCER: 4,
    trace.SpanKind.CONSUMER: 5,
}

_ANCHORS: ContextVar[dict[str, str]] = ContextVar("ontology_rsi_anchors", default={})


def new_trace_id() -> str:
    """A 128-bit OTel trace id in the 32-hex form the envelope requires."""
    return f"{random.getrandbits(128) or 1:032x}"


def _any_value(value: Any) -> dict[str, Any] | None:
    """One OTLP ``AnyValue``, as opposed to the ``KeyValue`` wrapper of :func:`_attribute`.

    The two shapes are not interchangeable: ``arrayValue.values`` is a repeated
    ``AnyValue``, so reusing :func:`_attribute` here nests a key/value pair inside
    every element and readers see a blank value.  Dicts and other composites have
    no ``AnyValue`` form and are canonicalized by :func:`span_event_attributes`.
    """
    if isinstance(value, bool):
        return {"boolValue": value}
    if isinstance(value, int):
        return {"intValue": str(value)}
    if isinstance(value, float):
        return {"doubleValue": value}
    if isinstance(value, str):
        return {"stringValue": value}
    if isinstance(value, (list, tuple)):
        values = [item for raw in value if (item := _any_value(raw)) is not None]
        return {"arrayValue": {"values": values}}
    return None


def _attribute(key: str, value: Any) -> dict[str, Any] | None:
    any_value = _any_value(value)
    if any_value is None:
        return None
    return {"key": key, "value": any_value}


def _attributes(mapping: Any) -> list[dict[str, Any]]:
    return [
        attribute
        for key, value in dict(mapping or {}).items()
        if (attribute := _attribute(str(key), value)) is not None
    ]


def span_event_attributes(payload: dict[str, Any]) -> dict[str, Any]:
    """Project a semantic-event payload onto OTLP span-event attributes.

    OTLP ``AnyValue`` has no composite form, so dict-carrying containers become
    canonical JSON text while an all-scalar list is kept as a real OTLP array and
    nulls are dropped: the trajectory document stays the authoritative copy.
    """
    values: dict[str, Any] = {}
    for key, value in payload.items():
        if value is None:
            continue
        if isinstance(value, _PRIMITIVE):
            values[str(key)] = value
        elif isinstance(value, (list, tuple)) and all(isinstance(item, _PRIMITIVE) for item in value):
            values[str(key)] = list(value)
        else:
            values[str(key)] = json.dumps(value, ensure_ascii=False, sort_keys=True)
    return values


def record_span_event(name: str, payload: dict[str, Any]) -> None:
    """Mirror one semantic event onto the active span.

    Every projection of a run — streamed frame, persisted trajectory, span event
    — reads the same payload from the run collector, so the three cannot drift.
    With observability off the active span is non-recording and this is a no-op.
    """
    span = trace.get_current_span()
    if not span.is_recording():
        return
    span.add_event(name, attributes=span_event_attributes(payload))


def span_to_otlp(span: ReadableSpan) -> dict[str, Any]:
    """Serialize one SDK span into the OTLP/JSON wire shape.

    Span events are serialized too, so a batch that failed to export keeps its
    semantic events and :func:`replay_observations` delivers them verbatim.
    """
    ctx = span.get_span_context()
    document: dict[str, Any] = {
        "traceId": f"{ctx.trace_id:032x}",
        "spanId": f"{ctx.span_id:016x}",
        "name": span.name or "span",
        "kind": _SPAN_KIND.get(span.kind, 1),
        "startTimeUnixNano": str(span.start_time or 0),
        "endTimeUnixNano": str(span.end_time or span.start_time or 0),
        "attributes": _attributes(span.attributes),
        "status": {"code": span.status.status_code.value},
    }
    if span.events:
        document["events"] = [
            {
                "name": event.name,
                "timeUnixNano": str(event.timestamp or 0),
                "attributes": _attributes(event.attributes),
            }
            for event in span.events
        ]
    if span.status.description:
        document["status"]["message"] = span.status.description
    if span.parent is not None:
        document["parentSpanId"] = f"{span.parent.span_id:016x}"
    return document


def otlp_payload(spans: Sequence[ReadableSpan]) -> dict[str, Any]:
    """Group spans into an ``OTLPTraceRequest`` document."""
    groups: dict[tuple[str, str | None], dict[str, Any]] = {}
    for span in spans:
        scope = span.instrumentation_scope
        key = (scope.name if scope else None, scope.version if scope else None)
        group = groups.setdefault(
            key,
            {
                "resource": {"attributes": _attributes(span.resource.attributes)},
                "scopeSpans": [
                    {"scope": {"name": key[0] or "", **({"version": key[1]} if key[1] else {})}, "spans": []}
                ],
            },
        )
        group["scopeSpans"][0]["spans"].append(span_to_otlp(span))
    return {"resourceSpans": list(groups.values())}


def post_otlp(endpoint: str, payload: dict[str, Any], timeout: float = EXPORT_TIMEOUT_SECONDS) -> None:
    """Send an OTLP/JSON batch; raise on any transport or status failure."""
    request = urllib.request.Request(
        endpoint,
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            if response.status >= 300:
                raise RuntimeError(f"collector returned HTTP {response.status}")
    except urllib.error.HTTPError as error:
        raise RuntimeError(f"collector returned HTTP {error.code}") from error
    except (urllib.error.URLError, OSError) as error:
        raise RuntimeError(f"collector unreachable: {error.reason or error}") from error


class AnchorSpanProcessor(SpanProcessor):
    """Copy the run's release anchors onto every span in the run."""

    def on_start(self, span: Any, parent_context: Any = None) -> None:
        for key, value in _ANCHORS.get().items():
            span.set_attribute(key, value)

    def on_end(self, span: ReadableSpan) -> None:
        return None


class SpoolingExporter(SpanExporter):
    """Export OTLP/JSON softly, persisting the batch on failure."""

    def __init__(
        self,
        endpoint: str,
        spool: Callable[[str | None, dict[str, Any], str], None] | None,
    ) -> None:
        self._endpoint = endpoint
        self._spool = spool
        self.exported = 0
        self.spooled = 0

    def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
        if not spans:
            return SpanExportResult.SUCCESS
        payload = otlp_payload(spans)
        trace_id = payload["resourceSpans"][0]["scopeSpans"][0]["spans"][0]["traceId"]
        try:
            post_otlp(self._endpoint, payload)
        except Exception as error:  # soft-fail: the run must not depend on the collector
            self.spooled += 1
            if self._spool is not None:
                self._spool(trace_id, payload, str(error))
        else:
            self.exported += 1
        return SpanExportResult.SUCCESS

    def shutdown(self) -> None:
        return None

    def force_flush(self, timeout_millis: int = TRACE_TIMEOUT_MS) -> bool:
        return True


@dataclass
class Observability:
    """Installed tracing provider, or a documented no-op when disabled."""

    enabled: bool
    endpoint: str
    service_name: str
    _provider: TracerProvider | None = None
    _exporter: SpoolingExporter | None = None

    @classmethod
    def install(
        cls,
        *,
        enabled: bool,
        endpoint: str,
        service_name: str,
        spool: Callable[[str | None, dict[str, Any], str], None] | None = None,
    ) -> "Observability":
        observability = cls(enabled=enabled, endpoint=endpoint, service_name=service_name)
        if not enabled:
            return observability
        exporter = SpoolingExporter(endpoint, spool)
        provider = TracerProvider(
            resource=Resource.create({"service.name": service_name}),
        )
        provider.add_span_processor(AnchorSpanProcessor())
        provider.add_span_processor(BatchSpanProcessor(exporter, max_export_batch_size=128))
        trace.set_tracer_provider(provider)
        observability._provider = provider
        observability._exporter = exporter
        return observability

    @contextmanager
    def run_span(self, trace_id: str, anchors: dict[str, Any]) -> Iterator[Any]:
        """Make ``trace_id`` the active trace and bind ``anchors`` to its spans."""
        if not self.enabled or self._provider is None:
            yield None
            return
        token = _ANCHORS.set({key: str(value) for key, value in anchors.items()})
        parent = trace.set_span_in_context(
            NonRecordingSpan(
                SpanContext(
                    trace_id=int(trace_id, 16),
                    span_id=random.getrandbits(64) or 1,
                    is_remote=False,
                    trace_flags=TraceFlags(TraceFlags.SAMPLED),
                ),
            ),
        )
        tracer = self._provider.get_tracer("agent_ontology_rsi")
        span = tracer.start_span(ROOT_SPAN_NAME, context=parent, attributes=_flat(anchors))
        context_token = context_api.attach(trace.set_span_in_context(span))
        try:
            yield span
            span.set_status(trace.StatusCode.OK)
        except Exception as error:
            span.set_status(trace.StatusCode.ERROR, str(error))
            span.record_exception(error)
            raise
        finally:
            context_api.detach(context_token)
            span.end()
            _ANCHORS.reset(token)

    def counters(self) -> dict[str, int]:
        if self._exporter is None:
            return {"exported_batches": 0, "spooled_batches": 0}
        return {
            "exported_batches": self._exporter.exported,
            "spooled_batches": self._exporter.spooled,
        }

    def flush(self) -> bool:
        return bool(self._provider and self._provider.force_flush(TRACE_TIMEOUT_MS))

    def shutdown(self) -> None:
        if self._provider is not None:
            self._provider.shutdown()


def _flat(anchors: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in anchors.items() if _attribute(key, value) is not None}


def replay_observations(store: Any, endpoint: str | None = None, limit: int = 50) -> dict[str, int]:
    """Push spooled batches to the collector, resolving or re-queuing each row."""
    pending = store.pending_observations(limit)
    replayed = 0
    failed = 0
    for record in pending:
        ids = [record.id]
        target = endpoint
        if target is None:
            failed += 1
            store.retry_observations(ids, "no collector endpoint configured")
            continue
        try:
            post_otlp(target, record.payload)
        except Exception as error:
            failed += 1
            store.retry_observations(ids, str(error))
        else:
            replayed += 1
            store.resolve_observations(ids)
    return {"replayed": replayed, "failed": failed, "remaining": len(store.pending_observations(limit))}


def _walk_spans(node: Any, found: list[dict[str, Any]]) -> None:
    if isinstance(node, dict):
        if "spanId" in node and "traceId" in node:
            found.append(node)
        for value in node.values():
            _walk_spans(value, found)
    elif isinstance(node, list):
        for value in node:
            _walk_spans(value, found)


def _span_attributes(span: dict[str, Any]) -> dict[str, Any]:
    values: dict[str, Any] = {}
    for attribute in span.get("attributes") or []:
        value = attribute.get("value") or {}
        for key in ("stringValue", "boolValue", "intValue", "doubleValue"):
            if key in value:
                values[attribute.get("key", "")] = value[key]
                break
    return values


def _trace_id_hex(value: Any) -> str:
    """Normalize a Tempo trace id: its JSON API base64-encodes 16-byte ids."""
    text = str(value)
    if _HEX_TRACE_ID.fullmatch(text):
        return text.lower()
    try:
        raw = base64.b64decode(text)
    except (binascii.Error, ValueError):
        return text
    return raw.hex() if len(raw) == 16 else text


def _span_event_names(node: Any, found: set[str]) -> None:
    if isinstance(node, dict):
        for event in node.get("events") or []:
            if isinstance(event, dict) and event.get("name"):
                found.add(str(event["name"]))
        for value in node.values():
            _span_event_names(value, found)
    elif isinstance(node, list):
        for value in node:
            _span_event_names(value, found)


def verify_spans(
    tempo_url: str,
    trace_id: str,
    anchors: Sequence[str] = (),
    events: Sequence[str] = (),
    *,
    timeout_seconds: float = 40.0,
    interval_seconds: float = 2.0,
) -> dict[str, Any]:
    """Poll Tempo for one trace and report whether the anchors reached its spans."""
    deadline = time.monotonic() + timeout_seconds
    spans: list[dict[str, Any]] = []
    document: Any = None
    error: str | None = None
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(
                f"{tempo_url.rstrip('/')}/api/traces/{trace_id}",
                timeout=EXPORT_TIMEOUT_SECONDS,
            ) as response:
                document = json.loads(response.read().decode("utf-8"))
        except Exception as pending:  # not indexed yet, or Tempo still starting
            error = str(pending)
            spans = []
        else:
            error = None
            spans = []
            _walk_spans(document, spans)
            if spans:
                break
        time.sleep(interval_seconds)

    anchor_keys = set(anchors)
    observed = {_trace_id_hex(span["traceId"]) for span in spans}
    per_key = {key: sum(1 for span in spans if key in _span_attributes(span)) for key in anchor_keys}
    span_events: set[str] = set()
    _span_event_names(document, span_events)
    expected = set(events)
    return {
        "reachable": not error,
        "last_error": error,
        "span_count": len(spans),
        "trace_ids": sorted(observed),
        "trace_id_matches": observed == {trace_id},
        "root_span": ROOT_SPAN_NAME in {span.get("name") for span in spans},
        "span_names": sorted({str(span.get("name")) for span in spans}),
        "anchors_on_spans": per_key,
        "anchors_complete": bool(anchor_keys) and all(count >= len(spans) for count in per_key.values()),
        "span_events": sorted(span_events),
        "events_on_spans": {name: name in span_events for name in sorted(expected)},
        "events_complete": bool(expected) and expected <= span_events,
    }


def _langfuse_get(
    host: str,
    path: str,
    public_key: str,
    secret_key: str,
    params: dict[str, Any] | None = None,
) -> tuple[int, Any]:
    """One authenticated Langfuse read: (status, document), 4xx/5xx as a status."""
    query = f"?{urllib.parse.urlencode(params)}" if params else ""
    credentials = base64.b64encode(f"{public_key}:{secret_key}".encode("utf-8")).decode("ascii")
    request = urllib.request.Request(
        f"{host.rstrip('/')}{path}{query}",
        headers={"Authorization": f"Basic {credentials}"},
    )
    try:
        with urllib.request.urlopen(request, timeout=EXPORT_TIMEOUT_SECONDS) as response:
            return response.status, json.loads(response.read().decode("utf-8") or "{}")
    except urllib.error.HTTPError as error:
        return error.code, None
    except (urllib.error.URLError, OSError, ValueError) as error:
        raise RuntimeError(f"langfuse unreachable: {getattr(error, 'reason', error)}") from error


def verify_langfuse(
    host: str,
    public_key: str,
    secret_key: str,
    trace_id: str,
    *,
    timeout_seconds: float = 90.0,
    interval_seconds: float = 3.0,
) -> dict[str, Any]:
    """Poll the Langfuse public API for the trace and observations of one run.

    A run's ``trace_id`` is the OTel trace id Langfuse ingests over OTLP, so the
    id carried by the SSE ``done`` frame is the only key a verifier needs.
    """
    report: dict[str, Any] = {
        "reachable": False,
        "last_error": None,
        "trace_found": False,
        "trace_id_matches": False,
        "trace_name": None,
        "observation_count": 0,
        "observation_types": [],
    }
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        try:
            status, trace = _langfuse_get(
                host,
                f"/api/public/traces/{trace_id}",
                public_key,
                secret_key,
            )
            observations_status, listing = _langfuse_get(
                host,
                "/api/public/observations",
                public_key,
                secret_key,
                {"traceId": trace_id, "limit": 100},
            )
        except RuntimeError as error:  # still starting: keep polling
            report["last_error"] = str(error)
            time.sleep(interval_seconds)
            continue

        report["reachable"] = True
        report["last_error"] = None
        report["trace_found"] = status == 200 and isinstance(trace, dict)
        rows = listing.get("data", []) if isinstance(listing, dict) else []
        report["observation_count"] = len(rows)
        report["observations_status"] = observations_status
        if report["trace_found"] and rows:
            report["trace_id_matches"] = trace.get("id") == trace_id
            report["trace_name"] = trace.get("name")
            report["observation_types"] = sorted({str(row.get("type")) for row in rows})
            report["observation_names"] = sorted({str(row.get("name")) for row in rows})
            return report
        time.sleep(interval_seconds)
    return report
