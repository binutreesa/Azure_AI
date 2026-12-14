import json
import uuid
from datetime import datetime, timezone

from src.accufile.domain.enums.constants import TRACE_CONTEXT_FIELD, DagId, EventType
from src.accufile.telemetry.tracing import inject_trace_context
from src.accufile.integrations.kafka_client.kafka_producer import AirflowKafkaProducerClient


class EventPublisher:
    """Event publisher for Kafka."""

    def __init__(self, topic, event_type, broadcast_name):
        if not topic:
            raise ValueError("EventPublisher requires a non-empty 'topic'.")
        if not broadcast_name:
            raise ValueError("EventPublisher requires a non-empty 'broadcast_name'.")

        self._kafka_client = AirflowKafkaProducerClient()
        self.broadcast_topic = topic
        self.accufile_broadcast_name = broadcast_name
        self.event_type = EventType(event_type)

    def publish_event(self, data, *, correlation_id=None, run_id=None):
        producer = self._kafka_client
        if self.event_type is EventType.BLOB_CREATED:
            event = self._build_peak_report_ready_event(data, correlation_id=correlation_id, run_id=run_id)
            producer.publish_event(
                topic=self.broadcast_topic,
                key=str(data.get("blob_name")),
                value=json.dumps(event),
            )
            return event
        if self.event_type is EventType.EMIT_LOGS:
            return None
        return None

    def _build_peak_report_ready_event(self, blob_data, *, correlation_id, run_id):
        return {
            "broadcast": self.accufile_broadcast_name,
            "event_id": str(uuid.uuid4()),
            "event_type": EventType.BLOB_CREATED.value,
            "event_time": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "dag_run_id": run_id,
            "source": DagId.ACCUFILE_PRODUCER.value,
            TRACE_CONTEXT_FIELD: inject_trace_context(),
            "data": {
                "correlation_id": correlation_id,
                "blob_data": blob_data,
            },
        }
