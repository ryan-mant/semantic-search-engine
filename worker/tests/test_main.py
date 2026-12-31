import json
import signal as py_signal
import sys
from unittest.mock import ANY, AsyncMock, MagicMock, Mock, patch

import pytest
from confluent_kafka import KafkaError, Message

from main import ConsoleJsonLogger, KafkaMessageConsumer, WorkerSettings, main


@pytest.fixture
def repo_mock() -> AsyncMock:
    return AsyncMock()


@pytest.fixture
def embedding_mock() -> AsyncMock:
    mock = AsyncMock()
    mock.generate.return_value = [0.1] * 384
    mock.generate_batch.return_value = [[0.1] * 384]
    return mock


@pytest.fixture
def vector_mock() -> AsyncMock:
    return AsyncMock()


def test_console_json_logger(capsys) -> None:
    logger = ConsoleJsonLogger()
    logger.info("hello info", {"extra_key": 123})
    captured = capsys.readouterr()
    log_data = json.loads(captured.out.strip())
    assert log_data["level"] == "INFO"
    assert log_data["message"] == "hello info"
    assert log_data["extra"] == {"extra_key": 123}
    
    logger.error("hello error")
    captured = capsys.readouterr()
    log_data = json.loads(captured.out.strip())
    assert log_data["level"] == "ERROR"
    
    logger.warning("hello warning")
    captured = capsys.readouterr()
    log_data = json.loads(captured.out.strip())
    assert log_data["level"] == "WARNING"

    logger.debug("hello debug")
    captured = capsys.readouterr()
    log_data = json.loads(captured.out.strip())
    assert log_data["level"] == "DEBUG"


@pytest.mark.asyncio
async def test_consumer_poll_none(repo_mock, embedding_mock, vector_mock) -> None:
    consumer_mock = Mock()
    settings = WorkerSettings()
    logger_mock = Mock()
    
    wrapper = KafkaMessageConsumer(
        consumer_mock, settings, logger_mock, repo_mock, embedding_mock, vector_mock
    )
    
    def consume_side_effect(num_messages, timeout):
        wrapper._running = False
        return []
        
    consumer_mock.consume.side_effect = consume_side_effect
    await wrapper.start()
    
    consumer_mock.subscribe.assert_called_once_with([settings.kafka.topic])
    consumer_mock.close.assert_called_once()


@pytest.mark.asyncio
async def test_consumer_poll_partition_eof(repo_mock, embedding_mock, vector_mock) -> None:
    consumer_mock = Mock()
    settings = WorkerSettings()
    logger_mock = Mock()
    
    wrapper = KafkaMessageConsumer(
        consumer_mock, settings, logger_mock, repo_mock, embedding_mock, vector_mock
    )
    
    msg_mock = Mock(spec=Message)
    err_mock = Mock()
    err_mock.code.return_value = KafkaError._PARTITION_EOF
    msg_mock.error.return_value = err_mock
    
    def consume_side_effect(num_messages, timeout):
        wrapper._running = False
        return [msg_mock]
        
    consumer_mock.consume.side_effect = consume_side_effect
    await wrapper.start()
    
    logger_mock.error.assert_not_called()


@pytest.mark.asyncio
async def test_consumer_poll_kafka_error(repo_mock, embedding_mock, vector_mock) -> None:
    consumer_mock = Mock()
    settings = WorkerSettings()
    logger_mock = Mock()
    
    wrapper = KafkaMessageConsumer(
        consumer_mock, settings, logger_mock, repo_mock, embedding_mock, vector_mock
    )
    
    msg_mock = Mock(spec=Message)
    err_mock = MagicMock()
    err_mock.code.return_value = 999
    err_mock.__str__.return_value = "connection timeout"
    msg_mock.error.return_value = err_mock
    
    def consume_side_effect(num_messages, timeout):
        wrapper._running = False
        return [msg_mock]
        
    consumer_mock.consume.side_effect = consume_side_effect
    await wrapper.start()
    
    logger_mock.error.assert_called_once_with(
        "Kafka error: connection timeout",
        {"code": 999}
    )


@pytest.mark.asyncio
async def test_consumer_poll_empty_payload(repo_mock, embedding_mock, vector_mock) -> None:
    consumer_mock = Mock()
    settings = WorkerSettings()
    logger_mock = Mock()
    
    wrapper = KafkaMessageConsumer(
        consumer_mock, settings, logger_mock, repo_mock, embedding_mock, vector_mock
    )
    
    msg_mock = Mock(spec=Message)
    msg_mock.error.return_value = None
    msg_mock.value.return_value = None
    
    def consume_side_effect(num_messages, timeout):
        wrapper._running = False
        return [msg_mock]
        
    consumer_mock.consume.side_effect = consume_side_effect
    await wrapper.start()
    
    logger_mock.warning.assert_called_once_with("Empty payload received")


@pytest.mark.asyncio
async def test_consumer_poll_valid_payload(repo_mock, embedding_mock, vector_mock) -> None:
    consumer_mock = Mock()
    settings = WorkerSettings()
    logger_mock = Mock()
    
    wrapper = KafkaMessageConsumer(
        consumer_mock, settings, logger_mock, repo_mock, embedding_mock, vector_mock
    )
    
    msg_mock = Mock(spec=Message)
    msg_mock.error.return_value = None
    payload = {
        "id": "doc-123",
        "content": "document text",
        "metadata": {"source": "kafka"},
        "created_at": "2026-06-30T23:59:59Z"
    }
    msg_mock.value.return_value = json.dumps(payload).encode("utf-8")
    
    def consume_side_effect(num_messages, timeout):
        wrapper._running = False
        return [msg_mock]
        
    consumer_mock.consume.side_effect = consume_side_effect
    await wrapper.start()
    
    repo_mock.update_status.assert_called_once_with("doc-123", "INDEXED")
    embedding_mock.generate_batch.assert_called_once_with(["document text"])
    vector_mock.upsert_batch.assert_called_once_with(
        doc_ids=["doc-123"],
        vectors=ANY,
        metadatas=[{"content": "document text", "source": "kafka"}]
    )
    consumer_mock.commit.assert_called_once_with(
        message=msg_mock, asynchronous=False
    )


@pytest.mark.asyncio
async def test_consumer_poll_poison_pill(repo_mock, embedding_mock, vector_mock) -> None:
    consumer_mock = Mock()
    dlq_producer_mock = Mock()
    settings = WorkerSettings()
    logger_mock = Mock()
    
    wrapper = KafkaMessageConsumer(
        consumer_mock,
        settings,
        logger_mock,
        repo_mock,
        embedding_mock,
        vector_mock,
        dlq_producer=dlq_producer_mock,
    )
    
    msg_mock = Mock(spec=Message)
    msg_mock.error.return_value = None
    msg_mock.partition.return_value = 2
    msg_mock.offset.return_value = 100
    msg_mock.key.return_value = b"doc-poison-1"
    msg_mock.value.return_value = b"{"
    
    def consume_side_effect(num_messages, timeout):
        wrapper._running = False
        return [msg_mock]
        
    consumer_mock.consume.side_effect = consume_side_effect
    await wrapper.start()
    
    logger_mock.error.assert_called_once_with(
        "Invalid message format (poison pill), skipping",
        {
            "error": ANY,
            "partition": 2,
            "offset": 100
        }
    )
    repo_mock.update_status.assert_called_once_with(
        "doc-poison-1", "FAILED", error=ANY
    )
    dlq_producer_mock.produce.assert_called_once_with(
        topic=settings.kafka.dlq_topic,
        key="doc-poison-1",
        value=ANY,
    )
    consumer_mock.commit.assert_called_once_with(
        message=msg_mock, asynchronous=False
    )


@pytest.mark.asyncio
async def test_consumer_mixed_batch_commits_only_once_after_processing(
    repo_mock, embedding_mock, vector_mock
) -> None:
    consumer_mock = Mock()
    dlq_producer_mock = Mock()
    settings = WorkerSettings()
    logger_mock = Mock()

    wrapper = KafkaMessageConsumer(
        consumer_mock,
        settings,
        logger_mock,
        repo_mock,
        embedding_mock,
        vector_mock,
        dlq_producer=dlq_producer_mock,
    )

    valid_msg = Mock(spec=Message)
    valid_msg.error.return_value = None
    valid_msg.partition.return_value = 0
    valid_msg.offset.return_value = 1
    valid_msg.value.return_value = json.dumps(
        {"id": "doc-1", "content": "valid content", "metadata": {}}
    ).encode("utf-8")

    poison_msg = Mock(spec=Message)
    poison_msg.error.return_value = None
    poison_msg.partition.return_value = 0
    poison_msg.offset.return_value = 2
    poison_msg.key.return_value = b"doc-2"
    poison_msg.value.return_value = b"invalid-json"

    def consume_side_effect(num_messages, timeout):
        wrapper._running = False
        return [valid_msg, poison_msg]

    consumer_mock.consume.side_effect = consume_side_effect
    await wrapper.start()

    vector_mock.upsert_batch.assert_called_once()
    repo_mock.update_status.assert_any_call("doc-2", "FAILED", error=ANY)
    repo_mock.update_status.assert_any_call("doc-1", "INDEXED")
    consumer_mock.commit.assert_called_once_with(
        message=poison_msg, asynchronous=False
    )


@pytest.mark.asyncio
async def test_consumer_poll_transient_exception(repo_mock, embedding_mock, vector_mock) -> None:
    consumer_mock = Mock()
    settings = WorkerSettings()
    logger_mock = Mock()
    
    vector_mock.upsert_batch.side_effect = RuntimeError("Database connection lost")

    wrapper = KafkaMessageConsumer(
        consumer_mock, settings, logger_mock, repo_mock, embedding_mock, vector_mock
    )
    
    msg_mock = Mock(spec=Message)
    msg_mock.error.return_value = None
    msg_mock.topic.return_value = "document-events"
    msg_mock.partition.return_value = 2
    msg_mock.offset.return_value = 100
    payload = {
        "id": "doc-999",
        "content": "some text",
        "metadata": {}
    }
    msg_mock.value.return_value = json.dumps(payload).encode("utf-8")
    
    def consume_side_effect(num_messages, timeout):
        wrapper._running = False
        return [msg_mock]
        
    consumer_mock.consume.side_effect = consume_side_effect
    
    with patch("asyncio.sleep", new_callable=AsyncMock):
        await wrapper.start()
    
    logger_mock.error.assert_called_once_with(
        "Transient error processing batch (offsets NOT committed)",
        {
            "error": ANY,
            "batch_size": 1,
            "retry_backoff_seconds": ANY,
        }
    )
    consumer_mock.commit.assert_not_called()
    consumer_mock.seek.assert_called_once()


def test_main_success() -> None:
    mock_consumer_cls = Mock()
    mock_consumer_instance = Mock()
    mock_consumer_cls.return_value = mock_consumer_instance
    mock_producer_cls = Mock()
    
    mock_wrapper_instance = Mock()
    mock_wrapper_instance.start = AsyncMock()
    
    with patch.dict(
        sys.modules,
        {"sentence_transformers": MagicMock(), "chromadb": MagicMock()},
    ), \
         patch("main.Consumer", mock_consumer_cls), \
         patch("main.Producer", mock_producer_cls), \
         patch("main.KafkaMessageConsumer", return_value=mock_wrapper_instance), \
         patch("motor.motor_asyncio.AsyncIOMotorClient"), \
         patch("main.signal.signal") as mock_signal:
         
        import asyncio
        asyncio.run(main())
        
        mock_consumer_cls.assert_called_once()
        mock_producer_cls.assert_called_once()
        mock_wrapper_instance.start.assert_called_once()
        
        shutdown_calls = [
            call for call in mock_signal.call_args_list 
            if call[0][0] in (py_signal.SIGINT, py_signal.SIGTERM)
            and "handle_shutdown" in str(call[0][1])
        ]
        assert len(shutdown_calls) == 2


def test_main_consumer_failure() -> None:
    mock_consumer_cls = Mock()
    mock_consumer_cls.side_effect = Exception("failed to initialize")
    
    with patch.dict(
        sys.modules,
        {"sentence_transformers": MagicMock(), "chromadb": MagicMock()},
    ), \
         patch("main.Consumer", mock_consumer_cls), \
         patch("motor.motor_asyncio.AsyncIOMotorClient"), \
         patch("main.signal.signal"), \
         patch("sys.exit", side_effect=SystemExit(1)):
         
        with pytest.raises(SystemExit) as exc_info:
            import asyncio
            asyncio.run(main())
            
        assert exc_info.value.code == 1


@pytest.mark.asyncio
async def test_observability_server_health_and_metrics() -> None:
    import asyncio

    from main import start_observability_server

    server = await start_observability_server(0)
    try:
        port = server.sockets[0].getsockname()[1]

        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n")
        await writer.drain()
        health_raw = await reader.read(4096)
        writer.close()
        assert b"200 OK" in health_raw
        assert b'"status":"alive"' in health_raw

        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
        await writer.drain()
        metrics_raw = await reader.read(65536)
        writer.close()
        assert b"200 OK" in metrics_raw
        assert b"worker_batches_total" in metrics_raw
        assert b"worker_kafka_consumer_lag" in metrics_raw
    finally:
        server.close()
        await server.wait_closed()


def test_extract_trace_context_and_consumer_lag() -> None:
    from main import WORKER_KAFKA_CONSUMER_LAG
    from src.domain.entities.document import Document

    consumer_mock = Mock()
    consumer_mock.get_watermark_offsets.return_value = (0, 15)
    wrapper = KafkaMessageConsumer(
        consumer_mock, WorkerSettings(), Mock(), Mock(), Mock(), Mock()
    )

    msg = Mock(spec=Message)
    msg.topic.return_value = "document-events"
    msg.partition.return_value = 0
    msg.offset.return_value = 10
    msg.headers.return_value = [
        ("traceparent", b"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
    ]
    doc = Document(id="d1", content="hi", metadata={})

    ctx = wrapper._extract_trace_context([(msg, doc)])
    assert ctx is not None

    wrapper._update_consumer_lag([(msg, doc)])
    lag_val = WORKER_KAFKA_CONSUMER_LAG.labels(topic="document-events", partition="0")._value.get()
    assert lag_val == 4.0


