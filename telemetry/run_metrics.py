"""Run metrics: one detailed JSON per correlation id, every log line placed in its trace / span tree.

EverPulse (``everpulse_exporter``) stays the compact lifecycle feed; run metrics keep the detail.
Written to ``<ACCUFILE_WORKFLOW_CONTAINER>/<ACCUFILE_BATCH_FOLDER>/<correlation_id>/run_metrics.json``::

    {
      "correlation_id": "batch_20261203_2200_4821930475610238",
      "traces": [                                # one per producer run; the consumer continues it
        {
          "trace_id": "...",
          "dag_runs": [                          # DAG runs in this trace (producer, then consumer)
            {
              "dag_id", "dag_run_id", "workflow", "status", "started_at", "ended_at", "error_type",
              "blob_name",                       # peak report of the run (once here, not on every log line)
              "context": {...},                  # Airflow context: dag, airflow_conf (trigger event / run conf), event fields
              "spans": [                         # this run's task spans; each try of a task is its own span
                {
                  "span_id", "parent_span_id",   # a consumer task's parent is the producer's publish span
                  "task_id", "task_name", "step_name", "step_group_name",
                  "step_status", "message",      # last lifecycle event of the span
                  "try_number", "started_at", "duration_ms",
                  "logs": [                      # log lines in this span; the lifecycle events carry the data:
                    {"message": "<step>_started", "status": "STARTED", "data": {"input_data": ...}},
                    {"message": "<step>_succeeded", "status": "SUCCESS", "duration_ms", "data": {"output_data": ...}},
                    {"message": "<step>_failed", "status": "FAILED", "duration_ms",
                     "error_type", "error_message", "error_detail"},   # error_detail: traceback
                    ...
                  ],
                  "spans": [ ...child step spans, same shape... ]
                }
              ]
            }
          ]
        }
      ],
      "logs": [...]                              # log lines outside any span (with dag_id, dag_run_id)
    }

Every ``@monitored_step`` call opens a span (new ``span_id``). Task spans are listed under their
DAG run; a step span is placed under the span with its ``parent_span_id`` in the same DAG run. Log lines are buffered in the task process and written once when
the task ends (and by the DAG run's end callback), so a task does one blob read + write. A rerun
of the same correlation id starts a new trace, so earlier runs stay in the file. Enabled by
``RUN_METRICS_ENABLED``.
"""

import json
import logging
from threading import RLock

from src.accufile.domain.enums.constants import StepStatus
from src.accufile.telemetry.audit import blob_target, correlation_blob_name, is_enabled
from src.accufile.telemetry.contracts import LogRecord

METRICS_FILE = "run_metrics.json"
# Already on the trace / DAG run / span entry: not repeated on every log line.
_RUN_FIELDS = (
    "correlation_id", "run_id", "workflow", "scope", "task_name", "step", "logger",
    "orchestrator", "airflow_details", "trace_id", "span_id", "parent_span_id",
)
_SPAN_RESULT_FIELDS = ("duration_ms",)
# Task-specific Airflow fields: not part of the DAG run's context.
_TASK_CONTEXT_FIELDS = {"task_id", "task", "try_number"}


def _find_span(spans: list[dict], span_id: str) -> dict | None:
    """The span with ``span_id`` anywhere in the tree."""
    for span in spans:
        if span["span_id"] == span_id:
            return span
        found = _find_span(span["spans"], span_id)
        if found is not None:
            return found
    return None


def apply_record(metrics: dict, record: LogRecord) -> None:
    """Add one log record to the correlation id's run metrics (``metrics`` is updated in place)."""
    details = record.airflow_details
    dag_id = details.dag_id if details else None
    traces = metrics.setdefault("traces", [])

    if record.scope == "run":
        # DAG run end (dag_run_succeeded / dag_run_failed callback): no span, so find the run by its id.
        dag_run = next((run for trace in traces for run in trace["dag_runs"] if run["dag_run_id"] == record.run_id), None)
        if dag_run is None:
            # The run ended before any of its tasks logged (e.g. dagrun timeout): no trace is known.
            dag_run = {"dag_id": dag_id, "dag_run_id": record.run_id, "workflow": record.workflow, "started_at": None, "spans": []}
            traces.append({"trace_id": None, "dag_runs": [dag_run]})
        if details and not dag_run.get("context"):
            dag_run["context"] = details.model_dump(exclude=_TASK_CONTEXT_FIELDS)
        if record.blob_name and not dag_run.get("blob_name"):
            dag_run["blob_name"] = record.blob_name
        dag_run["status"] = record.status
        dag_run["ended_at"] = record.timestamp
        if record.error_type:
            dag_run["error_type"] = record.error_type
        return

    line = record.to_log_dict()
    for key in _RUN_FIELDS:
        line.pop(key, None)
    if details and details.try_number is not None:
        line["try_number"] = details.try_number

    if record.span_id is None:
        metrics.setdefault("logs", []).append({"dag_id": dag_id, "dag_run_id": record.run_id, **line})
        return

    trace = next((t for t in traces if t["trace_id"] == record.trace_id), None)
    if trace is None:
        trace = {"trace_id": record.trace_id, "dag_runs": []}
        traces.append(trace)
    dag_run = next((run for run in trace["dag_runs"] if run["dag_run_id"] == record.run_id), None)
    if dag_run is None:
        dag_run = {
            "dag_id": dag_id,
            "dag_run_id": record.run_id,
            "workflow": record.workflow,
            "status": StepStatus.RUNNING,
            "started_at": record.timestamp,
            "context": details.model_dump(exclude=_TASK_CONTEXT_FIELDS) if details else None,
            "spans": [],
        }
        trace["dag_runs"].append(dag_run)
    if record.blob_name and not dag_run.get("blob_name"):
        dag_run["blob_name"] = record.blob_name
    # Same peak report as the run: not repeated on the log line.
    if line.get("blob_name") == dag_run.get("blob_name"):
        line.pop("blob_name", None)

    span = _find_span(dag_run["spans"], record.span_id)
    if span is None:
        # First line of the span (its "started" event): a step goes under its task span; a task span
        # (parent in another DAG run or the run's root span) is listed directly under its DAG run.
        span = {
            "span_id": record.span_id,
            "parent_span_id": record.parent_span_id,
            "task_id": details.task_id if details else None,
            "task_name": record.task_name,
            "step_name": record.step or record.task_name,
            "step_group_name": record.task_name,
            "step_status": None,
            "message": None,
            "started_at": record.timestamp,
            "logs": [],
            "spans": [],
        }
        parent = _find_span(dag_run["spans"], record.parent_span_id) if record.parent_span_id else None
        (parent["spans"] if parent is not None else dag_run["spans"]).append(span)

    if record.status:
        # Lifecycle event (started / succeeded / failed): the span's current state.
        span["step_status"] = record.status
        span["message"] = record.message
        span["try_number"] = details.try_number if details else None
        span.update({key: getattr(record, key) for key in _SPAN_RESULT_FIELDS if getattr(record, key) is not None})
    span["logs"].append(line)


class RunMetricsExporter:
    """Buffers the task's log records and merges them into the correlation id's run metrics file."""

    def __init__(self):
        self._lock = RLock()
        self._buffer: list[LogRecord] = []

    def add(self, record: LogRecord) -> None:
        # Only records inside a task / run scope; nothing at DAG parse time.
        if record.workflow is None or not is_enabled("RUN_METRICS_ENABLED"):
            return
        with self._lock:
            self._buffer.append(record)

    def flush(self, correlation_id: str | None) -> None:
        """Write the buffered records to ``correlation_id``'s run metrics file (the task's id, also for
        its business steps). Never raises: telemetry must not break the DAG."""
        with self._lock:
            records, self._buffer = self._buffer, []
        if not records:
            return
        try:
            target = blob_target()
            if target is None:
                return
            service, container = target
            blob_name = correlation_blob_name(correlation_id, METRICS_FILE)
            # Re-read first: the producer and consumer tasks (other processes) write the same file.
            text = service.download_text(container_name=container, blob_name=blob_name)
            metrics = json.loads(text) if text else {}
            metrics = metrics if isinstance(metrics, dict) else {}
            metrics["correlation_id"] = correlation_id
            for record in records:
                apply_record(metrics, record)
            service.upload_text(
                container_name=container,
                blob_name=blob_name,
                # Logged data can hold any type: non-JSON values are written as text.
                text=json.dumps(metrics, default=str, ensure_ascii=True),
                overwrite=True,
            )
        except Exception:
            logging.getLogger("accufile").warning("run metrics write failed for %s", correlation_id, exc_info=True)


run_metrics = RunMetricsExporter()
