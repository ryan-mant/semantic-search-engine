import sys
from unittest.mock import MagicMock

sys.modules["sentence_transformers"] = MagicMock()
sys.modules["chromadb"] = MagicMock()

from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient


@pytest.fixture()
def client() -> TestClient:
    with patch("src.main.AsyncIOMotorClient") as mock_motor, \
         patch("src.main.Producer") as mock_producer_cls, \
         patch("src.infrastructure.adapters.aws.s3.S3StorageAdapter") as mock_s3:
        mock_mongo_client = MagicMock()
        mock_mongo_client.__getitem__ = MagicMock(
            return_value="mock_db"
        )
        mock_motor.return_value = mock_mongo_client

        mock_producer = MagicMock()
        mock_producer_cls.return_value = mock_producer

        mock_s3.return_value = MagicMock()

        from src.main import app

        with TestClient(app) as tc:
            yield tc


def test_health_check(client: TestClient) -> None:
    response = client.get("/")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}

    live = client.get("/health/live")
    assert live.status_code == 200
    assert live.json() == {"status": "alive"}

    metrics_resp = client.get("/metrics")
    assert metrics_resp.status_code == 200
    assert "api_http_requests_total" in metrics_resp.text


def test_traceparent_propagates_to_api_json_logs(client: TestClient, capsys) -> None:
    trace_id = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
    resp = client.get(
        "/health/live",
        headers={"traceparent": f"00-{trace_id}-2222222222222222-01"},
    )
    assert resp.status_code == 200
    captured = capsys.readouterr()
    assert trace_id in captured.out
