from datetime import datetime
from unittest.mock import Mock

import pytest

from src.domain.entities.document import Document
from src.domain.exceptions import EventPublishingError
from src.infrastructure.adapters.kafka.producer import KafkaEventPublisher


def test_serialize_document_success() -> None:
    producer_mock = Mock()
    publisher = KafkaEventPublisher(producer_mock, "test-topic")
    doc = Document(
        id="doc-123",
        content="hello world",
        metadata={"author": "bob"},
        created_at=datetime(2023, 1, 1, 12, 0, 0)
    )
    result = publisher._serialize_document(doc)
    assert "doc-123" in result
    assert "hello world" in result
    assert "2023-01-01T12:00:00" in result


def test_serialize_document_failure() -> None:
    producer_mock = Mock()
    publisher = KafkaEventPublisher(producer_mock, "test-topic")
    doc = Document(
        id="doc-123",
        content="hello world",
        metadata={"unserializable": object()},
        created_at=datetime(2023, 1, 1, 12, 0, 0)
    )
    with pytest.raises(EventPublishingError) as exc_info:
        publisher._serialize_document(doc)
    assert "Failed to serialize document" in str(exc_info.value)


@pytest.mark.asyncio
async def test_publish_document_created_success() -> None:
    producer_mock = Mock()
    publisher = KafkaEventPublisher(producer_mock, "test-topic")
    doc = Document(
        id="doc-123",
        content="hello world",
        metadata={"author": "bob"},
        created_at=datetime(2023, 1, 1, 12, 0, 0)
    )

    await publisher.publish_document_created(doc)

    producer_mock.produce.assert_called_once()
    args, kwargs = producer_mock.produce.call_args
    assert kwargs["topic"] == "test-topic"
    assert kwargs["key"] == "doc-123"
    assert "hello world" in kwargs["value"]
    assert "headers" in kwargs
    assert kwargs["callback"] is not None


@pytest.mark.asyncio
async def test_publish_document_created_propagates_traceparent_header() -> None:
    from opentelemetry.sdk.trace import TracerProvider

    provider = TracerProvider()
    tracer = provider.get_tracer(__name__)
    producer_mock = Mock()
    publisher = KafkaEventPublisher(producer_mock, "test-topic")
    doc = Document(id="doc-trace", content="hello", metadata={})

    with tracer.start_as_current_span("test-span"):
        await publisher.publish_document_created(doc)

    _, kwargs = producer_mock.produce.call_args
    header_keys = [k for k, _ in kwargs["headers"]]
    assert "traceparent" in header_keys


@pytest.mark.asyncio
async def test_publish_document_created_buffer_error() -> None:
    producer_mock = Mock()
    producer_mock.produce.side_effect = BufferError("Queue full")
    publisher = KafkaEventPublisher(producer_mock, "test-topic")
    doc = Document(id="doc-123", content="hello world", metadata={})

    with pytest.raises(EventPublishingError) as exc_info:
        await publisher.publish_document_created(doc)
    assert "Kafka local producer queue is full" in str(exc_info.value)


@pytest.mark.asyncio
async def test_publish_document_created_generic_produce_error() -> None:
    producer_mock = Mock()
    producer_mock.produce.side_effect = RuntimeError("Something went wrong")
    publisher = KafkaEventPublisher(producer_mock, "test-topic")
    doc = Document(id="doc-123", content="hello world", metadata={})

    with pytest.raises(EventPublishingError) as exc_info:
        await publisher.publish_document_created(doc)
    assert "Failed to enqueue message to Kafka" in str(exc_info.value)



