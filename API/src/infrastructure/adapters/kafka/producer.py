import json
import logging
from typing import Any

from confluent_kafka import Producer
from opentelemetry import propagate, trace

from src.domain.entities.document import Document
from src.domain.exceptions import EventPublishingError
from src.domain.ports.event_publisher import EventPublisher

logger = logging.getLogger(__name__)
tracer = trace.get_tracer(__name__)


class KafkaEventPublisher(EventPublisher):

    def __init__(self, producer: Producer, topic: str) -> None:
        self._producer = producer
        self._topic = topic

    def _serialize_document(self, document: Document) -> str:
        try:
            document_dict: dict[str, Any] = {
                "id": document.id,
                "content": document.content,
                "metadata": document.metadata,
                "created_at": document.created_at.isoformat() if document.created_at else None,
            }
            return json.dumps(document_dict)
        except (TypeError, ValueError) as e:
            raise EventPublishingError(f"Failed to serialize document: {e}") from e

    async def publish_document_created(self, document: Document) -> None:
        serialized_data = self._serialize_document(document)

        def delivery_report(err: Any, msg: Any) -> None:
            if err is not None:
                logger.error(f"Kafka message delivery failed for doc {document.id}: {err}")

        with tracer.start_as_current_span("kafka.produce") as span:
            span.set_attribute("messaging.system", "kafka")
            span.set_attribute("messaging.destination", self._topic)
            if document.id:
                span.set_attribute("document.id", document.id)

            carrier: dict[str, str] = {}
            propagate.inject(carrier)
            headers: list[tuple[str, str | bytes | None]] = [
                (k, v.encode("utf-8")) for k, v in carrier.items()
            ]

            try:
                self._producer.produce(
                    topic=self._topic,
                    key=str(document.id) if document.id else None,
                    value=serialized_data,
                    headers=headers,
                    callback=delivery_report,
                )
                self._producer.poll(0)
            except BufferError as e:
                raise EventPublishingError(f"Kafka local producer queue is full: {e}") from e
            except Exception as e:
                raise EventPublishingError(f"Failed to enqueue message to Kafka: {e}") from e
