"""OpenTelemetry tracing for Accufile.

Spans use W3C Trace Context, so the ``trace_id``/``span_id`` written to every
log line match the spans in the tracing backend.

Exporters are switched on by config flags:
  TRACING_APPINSIGHTS_ENABLED -> Azure Monitor (Application Insights); needs
                                 APPLICATIONINSIGHTS_CONNECTION_STRING (Key Vault)
  off                         -> spans are not exported, ids are still
                                 generated for log correlation

EverPulse does not consume spans: it gets ``transaction_event``s from the log
records (see ``everpulse_exporter``).

Trace shape: all tasks of one DAG run share one trace. A consumer DAG run
triggered by a producer event continues the producer's trace through the
``trace_context`` field (W3C ``traceparent``) carried in the event.
"""

import hashlib
from contextlib import contextmanager
from threading import Lock

from opentelemetry import propagate, trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import NonRecordingSpan, SpanContext, TraceFlags

from src.accufile.config.loader import get_env_variable

SERVICE_NAME = "accufile"

# Log/context field -> span attribute name.
_SPAN_ATTRIBUTES = {
    "orchestrator": "accufile.orchestrator",
    "dag_id": "airflow.dag_id",
    "task_id": "airflow.task_id",
    "run_id": "airflow.run_id",
    "try_number": "airflow.try_number",
    "correlation_id": "accufile.correlation_id",
    "task_name": "accufile.task_name",
    "step": "accufile.step",
    "policy_number": "accufile.policy_number",
    "blob_name": "accufile.blob_name",
}

_lock = Lock()
_provider: TracerProvider | None = None


def configure_tracing() -> None:
    """Install the tracer provider once per process. Call at task run time, not DAG parse time."""
    global _provider
    with _lock:
        if _provider is not None:
            return
        current = trace.get_tracer_provider()
        if isinstance(current, TracerProvider):
            # Something (e.g. Airflow's own OTel setup) already installed an SDK provider: reuse it.
            _provider = current
            return
        provider = TracerProvider(
            resource=Resource.create({
                "service.name": get_env_variable("OTEL_SERVICE_NAME", SERVICE_NAME),
                "deployment.environment": get_env_variable("ENVIRONMENT", "unknown"),
            })
        )
        exporters = _build_exporters()
        for exporter in exporters:
            provider.add_span_processor(BatchSpanProcessor(exporter))
        trace.set_tracer_provider(provider)
        _provider = provider


def _enabled(key: str) -> bool:
    value = get_env_variable(key, False)
    if isinstance(value, str):
        return value.strip().lower() in ("1", "true", "yes")
    return bool(value)


def _build_exporters() -> list:
    exporters = []

    if _enabled("TRACING_APPINSIGHTS_ENABLED"):
        connection_string = get_env_variable("APPLICATIONINSIGHTS_CONNECTION_STRING")
        if not connection_string:
            raise ValueError(
                "TRACING_APPINSIGHTS_ENABLED is true but APPLICATIONINSIGHTS_CONNECTION_STRING is not set. "
                "Map it to its Key Vault secret in config/mapping.json."
            )
        from azure.monitor.opentelemetry.exporter import AzureMonitorTraceExporter

        exporters.append(AzureMonitorTraceExporter(connection_string=connection_string))

    return exporters


def flush_tracing(timeout_millis: int = 5000) -> None:
    """Export buffered spans. Airflow task processes exit right after the task, so flush per task."""
    if _provider is not None:
        _provider.force_flush(timeout_millis)


def span_attributes(fields: dict) -> dict:
    """Map known log/context fields to span attribute names, dropping empty values.

    Airflow ids are read from the nested ``airflow_details`` block.
    """
    airflow_details = fields.get("airflow_details")
    if hasattr(airflow_details, "model_dump"):
        airflow_details = airflow_details.model_dump()
    flat = {**fields, **(airflow_details if isinstance(airflow_details, dict) else {})}

    attributes = {}
    for key, value in flat.items():
        name = _SPAN_ATTRIBUTES.get(key)
        if name is None or value is None:
            continue
        attributes[name] = value if isinstance(value, (str, bool, int, float)) else str(value)
    return attributes


@contextmanager
def start_span(name: str, *, attributes: dict | None = None, parent=None):
    """Start a span as the current span (child of ``parent`` when given, else of the current span).

    Exceptions are recorded on the span and set its status to ERROR.
    """
    tracer = trace.get_tracer(SERVICE_NAME)
    with tracer.start_as_current_span(name, context=parent, attributes=attributes or None) as span:
        yield span


def current_trace_ids() -> dict:
    """``trace_id``/``span_id``/``parent_span_id`` of the current span as hex strings, or ``None``
    outside a span. The parent is the enclosing span (a task span for a step span)."""
    span = trace.get_current_span()
    span_context = span.get_span_context()
    if not span_context.is_valid:
        return {"trace_id": None, "span_id": None, "parent_span_id": None}
    parent = getattr(span, "parent", None)  # SDK spans only
    return {
        "trace_id": trace.format_trace_id(span_context.trace_id),
        "span_id": trace.format_span_id(span_context.span_id),
        "parent_span_id": trace.format_span_id(parent.span_id) if parent is not None else None,
    }


def inject_trace_context(carrier: dict | None = None) -> dict:
    """Write the current W3C trace context (``traceparent``) into ``carrier``."""
    carrier = {} if carrier is None else carrier
    propagate.inject(carrier)
    return carrier


def parent_context(carrier: dict | None = None, run_key: str | None = None):
    """Parent context for a task span.

    1. ``carrier``: a W3C trace context (``traceparent``) to continue, e.g. the producer's,
       carried in the event that triggered this run.
    2. Otherwise a trace id derived from ``run_key``, so every task of one run (each in its
       own process) lands in the same trace.
    """
    if carrier:
        return propagate.extract(carrier)
    if not run_key:
        return None

    digest = hashlib.sha256(run_key.encode()).digest()
    run_span = SpanContext(
        trace_id=int.from_bytes(digest[:16], "big") or 1,
        span_id=int.from_bytes(digest[16:24], "big") or 1,
        is_remote=True,
        trace_flags=TraceFlags(TraceFlags.SAMPLED),
    )
    return trace.set_span_in_context(NonRecordingSpan(run_span))
