import logging

from src.accufile.config.loader import get_env_variable

try:
    from airflow.sdk import BaseHook
except ImportError:
    from airflow.hooks.base import BaseHook

try:
    from confluent_kafka import Producer
except ImportError as exc:
    raise RuntimeError("confluent-kafka is required. Install it in the Airflow image to publish Kafka events.") from exc


class AirflowKafkaProducerClient:
    """Kafka producer backed by an Airflow connection."""

    def __init__(self):
        self.kafka_conn_id = get_env_variable("BROADCAST_KAFKA_CONN", "kafka_default")
        self.broadcast_topic = get_env_variable("BROADCAST_TOPIC", "Broadcast_Subscription")
        self._producer = None
        self._delivery_results = {"acknowledged": 0, "failed": 0, "errors": []}

    def _producer_config(self):
        try:
            conn = BaseHook.get_connection(self.kafka_conn_id)
        except Exception as ex:
            raise RuntimeError(
                f"Airflow connection '{self.kafka_conn_id}' not found. "
                "Provision it in Airflow Connections."
            ) from ex

        producer_conf = dict(conn.extra_dejson or {})
        if not producer_conf.get("bootstrap.servers"):
            raise RuntimeError(
                f"Airflow connection '{self.kafka_conn_id}' extra is missing "
                "'bootstrap.servers'. Configure the connection Extra JSON with "
                "the full confluent_kafka Producer config."
            )

        producer_conf.setdefault("error_cb", self._on_error)
        # librdkafka's own log lines (e.g. "%6|...|GETSUBSCRIPTIONS|...") go through Python logging at
        # their real level instead of stderr, which Airflow shows as ERROR.
        producer_conf.setdefault("logger", logging.getLogger("accufile.kafka"))
        return producer_conf

    def _get_producer(self):
        if self._producer is None:
            self._producer = Producer(self._producer_config())
        return self._producer

    def _on_delivery(self, err, msg):
        if err is not None:
            self._delivery_results["failed"] += 1
            self._delivery_results["errors"].append(str(err))
            print(f"KAFKA_DELIVERY_FAILED topic={msg.topic()} key={msg.key()} err={err}")
        else:
            self._delivery_results["acknowledged"] += 1
            print(
                f"KAFKA_DELIVERY_OK topic={msg.topic()} partition={msg.partition()} "
                f"offset={msg.offset()} key={msg.key()}"
            )

    def _on_error(self, err):
        print(f"KAFKA_PRODUCER_ERROR {err}")
        self._delivery_results["errors"].append(f"producer_error: {err}")

    def poll(self, timeout=0):
        return self._get_producer().poll(timeout)

    def flush(self, timeout=15):
        return self._get_producer().flush(timeout)

    def publish_event(self, value, key, flush_timeout=15, topic=None):
        producer = self._get_producer()
        kafka_topic = topic if topic else self.broadcast_topic
        producer.produce(
            topic=kafka_topic,
            key=key,
            value=value,
            on_delivery=self._on_delivery,
        )

        self.poll(0)

        remaining = self.flush(timeout=flush_timeout)
        if remaining > 0:
            raise RuntimeError(
                f"Kafka flush incomplete for topic '{kafka_topic}': remaining_messages={remaining}."
            )
