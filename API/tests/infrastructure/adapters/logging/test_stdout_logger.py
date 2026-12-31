import json

from src.infrastructure.adapters.logging.stdout_logger import StdoutJsonLogger


def test_stdout_json_logger_emits_structured_json(capsys) -> None:
    logger = StdoutJsonLogger(service_name="test-api")
    logger.info("document ingested", {"document_id": "doc-1"})

    captured = capsys.readouterr()
    payload = json.loads(captured.out.strip())
    assert payload["level"] == "INFO"
    assert payload["service"] == "test-api"
    assert payload["message"] == "document ingested"
    assert payload["extra"] == {"document_id": "doc-1"}
    assert payload["timestamp"].endswith("Z")


def test_stdout_json_logger_includes_trace_id_when_span_active(capsys) -> None:
    from opentelemetry.sdk.trace import TracerProvider

    provider = TracerProvider()
    tracer = provider.get_tracer(__name__)
    logger = StdoutJsonLogger(service_name="test-api")

    with tracer.start_as_current_span("active-span"):
        logger.info("traced log")

    captured = capsys.readouterr()
    payload = json.loads(captured.out.strip())
    assert "trace_id" in payload
    assert len(payload["trace_id"]) == 32
    assert "span_id" in payload
