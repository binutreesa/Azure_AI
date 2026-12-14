"""Telemetry contracts: the structured log record and the sink payloads built from it.

These models belong to telemetry only. Business contracts (``src/accufile/domain/contracts``)
never carry orchestrator details. Everything Airflow-specific is read in one place,
``AirflowDetails.from_context``, and logged as the ``airflow_details`` block.

Log line shape (``LogRecord.to_log_dict``)::

    {
      "timestamp", "level", "logger", "message",
      "trace_id", "span_id",                       # log <-> trace correlation
      "correlation_id", "run_id",                  # business correlation (always present)
      "blob_name", "policy_number",
      "workflow", "scope",                         # producer/consumer; run/task/step
      "task_name", "step", "status", "duration_ms", "error_type", "error_message",
      "orchestrator",
      "airflow_details": {...},                    # only when orchestrator == airflow
      "versions": {...},                           # rule/standards/prompt/model/data versions
      "data": {...}                                # topic, event, input_data, output_data
    }
"""

from datetime import datetime, timezone
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from src.accufile.domain.contracts.workflow_contracts import correlation_id_for_run
from src.accufile.domain.enums.constants import TRACE_CONTEXT_FIELD, DagId, Orchestrator, Workflow

# Logical workflow per DAG: EverPulse transaction suffix and blob folder.
_WORKFLOWS = {
    DagId.ACCUFILE_PRODUCER: Workflow.PRODUCER,
    DagId.ACCUFILE_START_DAG: Workflow.CONSUMER,
}
# Airflow fields repeated on every log line; the full block is logged once per task (task start).
_COMPACT_AIRFLOW_FIELDS = ("dag_id", "task_id", "try_number")
_VERSION_FIELDS = ("rule_version", "standards_version", "prompt_version", "model_version", "data_version")
_DATA_FIELDS = ("topic", "event", "input_data", "output_data")


def _dict(value) -> dict:
    return value if isinstance(value, dict) else {}


class AirflowDetails(BaseModel):
    """Everything Airflow-related about the current task or DAG run, read from the Airflow context."""

    model_config = ConfigDict(extra="ignore")

    dag_id: str | None = None
    task_id: str | None = None
    try_number: int | None = None
    dag: str | None = None
    task: str | None = None
    airflow_conf: dict = Field(default_factory=dict)
    # Triggering broadcast event metadata (from the DAG params).
    source: str | None = None
    event_id: str | None = None
    broadcast: str | None = None
    # run_id of the DAG run that published the trigger event (the producer); not this run's id.
    trigger_dag_run_id: str | None = None
    event_time: str | None = None
    event_type: str | None = None

    # Also read from the context, but logged as top-level log fields, not inside airflow_details.
    run_id: str | None = Field(default=None, exclude=True)
    correlation_id: str | None = Field(default=None, exclude=True)
    blob_name: str | None = Field(default=None, exclude=True)
    trace_context: dict = Field(default_factory=dict, exclude=True)

    @classmethod
    def from_context(cls, context: dict | None, *, include_task: bool = True) -> "AirflowDetails | None":
        """Read the Airflow task (or DAG callback) context; ``None`` when it is not an Airflow context.

        ``include_task=False`` for DAG-level callbacks: Airflow 3 also passes them the last handled
        task instance (e.g. a skipped task), but a run-level event is not about any task.
        """
        context = context or {}
        dag_run = context.get("dag_run")
        task_instance = (context.get("ti") or context.get("task_instance")) if include_task else None
        if dag_run is None and task_instance is None:
            return None

        dag = context.get("dag")
        task = context.get("task") if include_task else None
        params = _dict(context.get("params"))
        conf = _dict(getattr(dag_run, "conf", None))
        params_data = _dict(params.get("data"))
        conf_data = _dict(conf.get("data"))
        blob_data = _dict(params_data.get("blob_data")) or _dict(conf_data.get("blob_data"))
        trigger_event = params or conf

        dag_id = getattr(dag_run, "dag_id", None) or getattr(dag, "dag_id", None) or getattr(task_instance, "dag_id", None)
        task_id = getattr(task_instance, "task_id", None)
        run_id = getattr(dag_run, "run_id", None) or getattr(task_instance, "run_id", None) or context.get("run_id")
        run_start = (
            getattr(dag_run, "run_after", None)
            or getattr(dag_run, "logical_date", None)
            or getattr(dag_run, "start_date", None)
        )

        return cls(
            dag_id=dag_id,
            task_id=task_id,
            try_number=getattr(task_instance, "try_number", None),
            dag=repr(dag) if dag is not None else (f"<DAG: {dag_id}>" if dag_id else None),
            task=repr(task) if task is not None else (f"<Task(PythonOperator): {task_id}>" if task_id else None),
            airflow_conf=conf,
            source=trigger_event.get("source"),
            event_id=trigger_event.get("event_id"),
            broadcast=trigger_event.get("broadcast"),
            trigger_dag_run_id=trigger_event.get("dag_run_id"),
            event_time=trigger_event.get("event_time"),
            event_type=trigger_event.get("event_type"),
            run_id=run_id,
            correlation_id=(
                params_data.get("correlation_id")
                or conf_data.get("correlation_id")
                or conf.get("correlation_id")
                or params.get("correlation_id")
                # Only the producer creates correlation ids (same id its tasks derive, see
                # correlation_id_for_dag_run). Other DAGs must receive one: never invent a new id there.
                or (correlation_id_for_run(dag_id, run_id, run_start) if run_id and dag_id == DagId.ACCUFILE_PRODUCER else None)
            ),
            blob_name=blob_data.get("blob_name") or blob_data.get("file_name"),
            trace_context=_dict(conf.get(TRACE_CONTEXT_FIELD)) or _dict(params.get(TRACE_CONTEXT_FIELD)),
        )

    @property
    def workflow(self) -> str | None:
        return _WORKFLOWS.get(self.dag_id, self.dag_id)

    @property
    def run_key(self) -> str | None:
        """Identifies the DAG run: every task of the run joins the same trace."""
        return f"{self.dag_id}:{self.run_id}" if self.dag_id and self.run_id else None

    def compact(self) -> dict:
        return self.model_dump(include=set(_COMPACT_AIRFLOW_FIELDS))


class LogFields(BaseModel):
    """Fields accepted by ``bind_context`` / ``log_event``. Unknown keys are dropped."""

    model_config = ConfigDict(extra="ignore")

    orchestrator: str | None = None
    # Logical workflow (e.g. "producer" / "consumer") and what the event is about:
    # "run" (whole workflow run), "task" or "step". Orchestrator-neutral.
    workflow: str | None = None
    scope: str | None = None
    correlation_id: str | None = None
    run_id: str | None = None
    blob_name: str | None = None
    policy_number: str | None = None
    task_name: str | None = None
    step: str | None = None
    status: str | None = None
    duration_ms: float | None = None
    error_type: str | None = None
    error_message: str | None = None
    # Failure details for run metrics (traceback); not sent to EverPulse.
    error_detail: str | None = None
    rule_version: str | None = None
    standards_version: str | None = None
    prompt_version: str | None = None
    model_version: str | None = None
    data_version: str | None = None
    topic: str | None = None
    event: Any = None
    input_data: Any = None
    output_data: Any = None
    airflow_details: AirflowDetails | None = None

    @classmethod
    def clean(cls, values: dict) -> dict:
        """Validate ``values`` and return only the known, non-empty fields."""
        return cls.model_validate(values).model_dump(exclude_none=True, exclude_unset=True)


class LogRecord(LogFields):
    """One structured log event: bound context + event fields + trace ids."""

    timestamp: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    level: str = "INFO"
    logger: str = "accufile"
    message: str
    trace_id: str | None = None
    span_id: str | None = None
    # Enclosing span (the task span for a step span): builds the span tree in run metrics.
    parent_span_id: str | None = None

    def to_log_dict(self, *, full_airflow_details: bool = False) -> dict:
        record = {
            "timestamp": self.timestamp,
            "level": self.level,
            "logger": self.logger,
            "correlation_id": self.correlation_id,
            "run_id": self.run_id,
            "trace_id": self.trace_id,
            "span_id": self.span_id,
            "message": self.message,

        }
        optional = {
            "parent_span_id": self.parent_span_id,
            "blob_name": self.blob_name,
            "policy_number": self.policy_number,
            "workflow": self.workflow,
            "scope": self.scope,
            "task_name": self.task_name,
            "step": self.step,
            "status": self.status,
            "duration_ms": self.duration_ms,
            "error_type": self.error_type,
            "error_message": self.error_message,
            "error_detail": self.error_detail,
            "orchestrator": self.orchestrator,
        }
        record.update({key: value for key, value in optional.items() if value is not None})

        if self.airflow_details is not None and self.orchestrator == Orchestrator.AIRFLOW:
            record["airflow_details"] = (
                self.airflow_details.model_dump() if full_airflow_details else self.airflow_details.compact()
            )

        versions = {key: getattr(self, key) for key in _VERSION_FIELDS if getattr(self, key) is not None}
        if versions:
            record["versions"] = versions
        data = {key: getattr(self, key) for key in _DATA_FIELDS if getattr(self, key) is not None}
        if data:
            record["data"] = data
        return record


class EverPulseStatus(StrEnum):
    SUCCESS = "success"
    FAILED = "failed"
    WARNING = "warning"
    PROCESSING = "processing"


class EverPulseAirflowInfo(BaseModel):
    dag_id: str | None = None
    task_id: str | None = None
    try_number: int = 1
    dag_run_id: str | None = None


class EverPulseEvent(BaseModel):
    """EverPulse ``transaction_event``, based on ``EventData`` in aihub_commonlib (ClaimsIndexing).

    Differences: ``id`` is the workflow run id, ``trace_id``/``span_id`` replace
    ``step_key``/``step_number``, and the unused ``allow_reactivate`` /
    ``submission_of_day`` / ``use_case`` are left out.
    """

    model_config = ConfigDict(use_enum_values=True)

    event_type: str = "transaction_event"
    id: str | None = None
    platform: str = "aihub"
    transaction_id: str | None = None
    timestamp: str | None = None
    project: str | None = None
    source: str | None = None
    status: EverPulseStatus = EverPulseStatus.SUCCESS
    step: str | None = None
    step_group_name: str | None = None
    trace_id: str | None = None
    span_id: str | None = None
    information: dict = Field(default_factory=dict)
    transaction_complete: bool = False
