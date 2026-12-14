"""Lifecycle telemetry: ``@monitored_step(name)`` logs ``<name>_started`` / ``_succeeded`` /
``_failed`` inside a span, for Airflow tasks and business steps alike.

* Airflow task: the decorated callable receives the Airflow context as keyword arguments.
  ``AirflowDetails.from_context`` reads it; logging and tracing are configured for the task
  process, the span continues the run's trace and is flushed when the task ends.
* Business step: ``correlation_id``/``run_id`` come from the batch
  dict passed as first argument; the span is a child of the task's span.

``dag_run_succeeded`` / ``dag_run_failed`` are the DAG-level callbacks for the run's final status.
"""

from contextlib import contextmanager
from functools import wraps
import inspect
import logging
import traceback
from time import perf_counter

from src.accufile.config.loader import get_env_variable
from src.accufile.domain.enums.constants import Orchestrator, StepStatus

from .contracts import AirflowDetails
from .logging import bind_context, configure_logging, current_context, everpulse, log_event, reset_context
from .run_metrics import run_metrics
from .tracing import configure_tracing, flush_tracing, parent_context, span_attributes, start_span

_OUTCOME = {StepStatus.STARTED: "started", StepStatus.SUCCESS: "succeeded", StepStatus.FAILED: "failed"}
# Exception text kept on failure events (a pydantic ValidationError lists every field error).
MAX_ERROR_MESSAGE = 2000
# Traceback kept on failure events (the end: where the error was raised, with its cause chain).
MAX_ERROR_DETAIL = 8000


def _orchestration_fields(details: AirflowDetails, scope: str) -> dict:
    orchestrator = get_env_variable("ORCHESTRATOR", Orchestrator.AIRFLOW)
    fields = {
        "orchestrator": orchestrator,
        "workflow": details.workflow,
        "scope": scope,
        "run_id": details.run_id,
        "correlation_id": details.correlation_id,
        "blob_name": details.blob_name,
    }
    if orchestrator == Orchestrator.AIRFLOW:
        fields["airflow_details"] = details.model_dump()
    return fields


@contextmanager
def _lifecycle(name: str, fields: dict, *, parent=None, is_task: bool = False, input_data=None):
    """Bind ``fields``, open the span and log start / success / failure with the duration.

    Yields a dict: set ``"result"`` to the callable's return value. For a task that is its XCom,
    logged as ``output_data`` on the success event; for a business step its summary is logged
    (``input_data`` on the start event, ``output_data`` on success).
    """
    token = bind_context(**fields)
    started = perf_counter()
    outcome = {}

    def record(status: str, **extra):
        log_event(
            f"{name}_{_OUTCOME[status]}",
            level=logging.ERROR if status == StepStatus.FAILED else logging.INFO,
            status=status,
            # Full Airflow details (conf, trigger event) once per task, at its start.
            full_airflow_details=is_task and status == StepStatus.STARTED,
            **extra,
        )

    try:
        with start_span(name, attributes=span_attributes(current_context()), parent=parent):
            record(StepStatus.STARTED, input_data=input_data)
            try:
                yield outcome
            except Exception as exc:
                record(
                    StepStatus.FAILED,
                    duration_ms=round(1000 * (perf_counter() - started), 2),
                    error_type=type(exc).__name__,
                    error_message=str(exc)[:MAX_ERROR_MESSAGE],
                    error_detail="".join(traceback.format_exception(exc))[-MAX_ERROR_DETAIL:],
                )
                raise
            record(
                StepStatus.SUCCESS,
                duration_ms=round(1000 * (perf_counter() - started), 2),
                output_data=outcome.get("result") if is_task else _summary(outcome.get("result")),
            )
    finally:
        reset_context(token)


def _summary(value):
    """Business step data for run metrics: values as they are, lists as their size (the policy
    lists and folder inventories are large and would be repeated by every step). ``run_params``
    (the trigger event) is left out: run metrics keep it once, in the DAG run's ``context``."""
    if isinstance(value, dict):
        return {key: _summary(item) for key, item in value.items() if key != "run_params"}
    if isinstance(value, list):
        return f"list[{len(value)}]"
    return value


@contextmanager
def _monitored(name: str, args: tuple, kwargs: dict):
    details = AirflowDetails.from_context(kwargs)
    if details is None:
        # Business step: correlation ids come from the batch dict passed as first argument.
        batch = args[0] if args and isinstance(args[0], dict) else {}
        with _lifecycle(
            name,
            {"step": name, "scope": "step", "correlation_id": batch.get("correlation_id"), "run_id": batch.get("run_id")},
            input_data=_summary(batch) if batch else None,
        ) as outcome:
            yield outcome
        return

    # Airflow task. Configure at run time, not at DAG parse time: config loads Key Vault.
    configure_logging()
    configure_tracing()
    try:
        with _lifecycle(
            name,
            {**_orchestration_fields(details, "task"), "task_name": name},
            parent=parent_context(details.trace_context, details.run_key),
            is_task=True,
        ) as outcome:
            yield outcome
    finally:
        # Airflow task processes exit right after the task: write the task's EverPulse events and
        # log lines, and export the buffered spans now.
        everpulse.flush()
        run_metrics.flush(details.correlation_id)
        flush_tracing()


def monitored_step(name):
    """Log the start, success and failure of an Airflow task or a business step (sync or async)."""
    def decorator(func):
        if inspect.iscoroutinefunction(func):
            @wraps(func)
            async def async_wrapper(*args, **kwargs):
                with _monitored(name, args, kwargs) as outcome:
                    outcome["result"] = await func(*args, **kwargs)
                    return outcome["result"]
            return async_wrapper

        @wraps(func)
        def wrapper(*args, **kwargs):
            with _monitored(name, args, kwargs) as outcome:
                outcome["result"] = func(*args, **kwargs)
                return outcome["result"]
        return wrapper

    return decorator


def _dag_run_finished(context: dict, status: str) -> None:
    """Log the DAG run's final status (``scope="run"``).

    Catches runs whose tasks could not log their own end (killed worker, dagrun timeout,
    upstream_failed). On Airflow 3 this runs in the DAG processor: it must not use XCom
    and must never raise.
    """
    try:
        configure_logging()
        details = AirflowDetails.from_context(context, include_task=False)
        if details is None:
            return
        token = bind_context(**_orchestration_fields(details, "run"), task_name=details.dag_id)
        try:
            failed = status == StepStatus.FAILED
            log_event(
                f"{details.dag_id}_run_{'failed' if failed else 'succeeded'}",
                level=logging.ERROR if failed else logging.INFO,
                status=status,
                # Airflow's reason, e.g. "task_failure" or "timed_out".
                error_type=context.get("reason") if failed else None,
                full_airflow_details=True,
            )
        finally:
            reset_context(token)
        everpulse.flush()
        run_metrics.flush(details.correlation_id)
    except Exception:
        logging.getLogger("accufile").warning("dag run callback telemetry failed", exc_info=True)


def dag_run_succeeded(context):
    """DAG-level ``on_success_callback``."""
    _dag_run_finished(context, StepStatus.SUCCESS)


def dag_run_failed(context):
    """DAG-level ``on_failure_callback``."""
    _dag_run_finished(context, StepStatus.FAILED)
