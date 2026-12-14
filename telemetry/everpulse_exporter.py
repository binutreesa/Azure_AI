"""EverPulse events: one ``transaction_event`` per task/step outcome.

Events use the EverPulse ``EventData`` shape (``EverPulseEvent``, same as ClaimsIndexing).
The correlation id is one transaction (``transaction_id`` = ``correlation_id``) covering the producer and the
consumer run. It is closed by the consumer run's end, or by a failed producer run
(``scope="run"``: ``dag_run_succeeded`` / ``dag_run_failed``). Only neutral log fields are used
here; the Airflow context is read in ``AirflowDetails.from_context``.

Events carry the lifecycle only: step, status, duration and error. Input / output data and the
Airflow context are not sent here; they are in the run metrics file (``run_metrics``).

Enabled by ``TRACING_EVERPULSE_ENABLED``; ``EVERPULSE_SINK`` picks where they go:
  blob  -> kept in the task process and appended once, when the task ends (``flush``), to
           ``<ACCUFILE_WORKFLOW_CONTAINER>/<ACCUFILE_BATCH_FOLDER>/<correlation_id>/everpulse_events.json``
           (preview until EverPulse is available)
  kafka -> published to ``KAFKA_EVERPULSE_TOPIC`` as each event happens, keyed by ``transaction_id``
The payload is identical for both sinks, so switching to Kafka is a config change only.
"""

import json
import logging
from threading import RLock

from src.accufile.config.loader import get_env_variable
from src.accufile.domain.enums.constants import StepStatus, Workflow
from src.accufile.telemetry.audit import blob_target, correlation_blob_name, is_enabled
from src.accufile.telemetry.contracts import EverPulseAirflowInfo, EverPulseEvent, EverPulseStatus, LogRecord

EVENTS_FILE = "everpulse_events.json"

_STATUS = {
    StepStatus.STARTED: EverPulseStatus.PROCESSING,
    StepStatus.SUCCESS: EverPulseStatus.SUCCESS,
    StepStatus.FAILED: EverPulseStatus.FAILED,
}


def to_everpulse_event(record: LogRecord) -> EverPulseEvent | None:
    """Map a task/step lifecycle log record to an EverPulse event; ``None`` for other log lines."""
    status = _STATUS.get(record.status or "")
    if status is None:
        return None

    project = get_env_variable("EVERPULSE_PROJECT", "accufile")
    information = {
        "message": record.message,
        "peak_report_name": record.blob_name.split("/")[-1] if record.blob_name else None,
        "duration_ms": record.duration_ms,
        "error_type": record.error_type,
        "error_message": record.error_message,
    }
    if record.airflow_details is not None:
        information["airflow_info"] = EverPulseAirflowInfo(
            dag_id=record.airflow_details.dag_id,
            task_id=record.airflow_details.task_id,
            try_number=record.airflow_details.try_number or 1,
            dag_run_id=record.run_id,
        ).model_dump()

    if record.scope == "run":
        # Same step names as ClaimsIndexing's DAG lifecycle events. The producer's success does not
        # close the batch transaction: the consumer run continues it.
        step = "dag_run_failed" if status == EverPulseStatus.FAILED else "dag_run_succeeded"
        transaction_complete = status == EverPulseStatus.FAILED or record.workflow != Workflow.PRODUCER
    else:
        step = record.step or record.task_name
        transaction_complete = False

    return EverPulseEvent(
        id=record.run_id,
        transaction_id=record.correlation_id,
        timestamp=record.timestamp,
        project=project,
        source=record.orchestrator,
        status=status,
        step=step,
        step_group_name=record.task_name,
        trace_id=record.trace_id,
        span_id=record.span_id,
        information={key: value for key, value in information.items() if value is not None},
        transaction_complete=transaction_complete,
    )


class EverPulseExporter:
    """Sends EverPulse events for lifecycle log records to the configured sink."""

    def __init__(self):
        self._lock = RLock()
        self._producer = None
        self._logger = logging.getLogger("accufile")
        # Blob sink: events of the current task process per blob name, written by ``flush``.
        self._pending: dict[str, list[dict]] = {}

    def send(self, record: LogRecord) -> None:
        if not isinstance(record, LogRecord) or not is_enabled("TRACING_EVERPULSE_ENABLED"):
            return
        try:
            event = to_everpulse_event(record)
            if event is None:
                return
            # XCom / context data can hold any type: non-JSON values are sent as text.
            payload = json.loads(json.dumps(event.model_dump(), default=str))
            if str(get_env_variable("EVERPULSE_SINK", "blob")).strip().lower() == "kafka":
                self._publish_kafka(payload)
            else:
                with self._lock:
                    self._pending.setdefault(correlation_blob_name(record.correlation_id, EVENTS_FILE), []).append(payload)
        except Exception:
            # Telemetry must never break DAG execution.
            self._logger.warning("everpulse emit failed", exc_info=True)

    def flush(self) -> None:
        """Blob sink: append the task's events, one write per events file. Called when the task
        (or the DAG run callback) ends. Never raises."""
        with self._lock:
            pending, self._pending = self._pending, {}
        for blob_name, payloads in pending.items():
            try:
                self._append_blob(payloads, blob_name)
            except Exception:
                self._logger.warning("everpulse write failed for %s", blob_name, exc_info=True)

    def _publish_kafka(self, payload: dict) -> None:
        topic = get_env_variable("KAFKA_EVERPULSE_TOPIC")
        if not topic:
            # Never fall back to the producer's default (broadcast) topic.
            raise ValueError("EVERPULSE_SINK=kafka but KAFKA_EVERPULSE_TOPIC is not set.")
        if self._producer is None:
            from src.accufile.integrations.kafka_client.kafka_producer import AirflowKafkaProducerClient

            self._producer = AirflowKafkaProducerClient()
        self._producer.publish_event(
            value=json.dumps(payload),
            key=payload.get("transaction_id") or "unknown",
            topic=topic,
        )

    def _append_blob(self, payloads: list[dict], blob_name: str) -> None:
        """Append to the batch's events file. It is re-read before the append: the producer and
        consumer tasks (other processes) write to the same file."""
        target = blob_target()
        if target is None:
            return
        service, container = target

        with self._lock:
            events = self._load(service, container, blob_name)
            events.extend(payloads)
            service.upload_text(
                container_name=container,
                blob_name=blob_name,
                text=json.dumps(events, ensure_ascii=True),
                overwrite=True,
            )

    def _load(self, service, container: str, blob_name: str) -> list[dict]:
        try:
            text = service.download_text(container_name=container, blob_name=blob_name)
            events = json.loads(text) if text else []
            return events if isinstance(events, list) else []
        except Exception:
            self._logger.warning("could not load existing everpulse events %s; starting a new file", blob_name, exc_info=True)
            return []
