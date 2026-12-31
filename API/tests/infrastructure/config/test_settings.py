import os
from unittest import mock

from src.infrastructure.config.settings import (
    AWSSettings,
    KafkaSettings,
    SecuritySettings,
    Settings,
)


def test_settings_default() -> None:
    with mock.patch.dict(os.environ, {}, clear=True):
        settings = Settings()
        assert settings.aws.region == "us-east-1"
        assert settings.kafka.bootstrap_servers == "localhost:9092"
        assert settings.kafka.topic == "document-events"
        assert settings.kafka.acks == "all"
        assert settings.kafka.enable_idempotence is True
        assert settings.kafka.compression_type == "lz4"
        assert settings.kafka.linger_ms == 10
        assert settings.kafka.batch_size == 32768
        assert settings.kafka.delivery_timeout_ms == 120000
        assert settings.kafka.max_in_flight_requests_per_connection == 5
        assert settings.security.jwt_algorithm == "HS256"
        assert settings.security.auth_enabled is True
        assert settings.security.rate_limit_requests == 60
        assert settings.security.max_document_chars == 200_000


def test_settings_env_override() -> None:
    env_vars = {
        "AWS_REGION": "us-west-2",
        "AWS_S3_BUCKET": "my-test-bucket",
        "AWS_ACCESS_KEY_ID": "test-key",
        "AWS_SECRET_ACCESS_KEY": "test-secret",
        "KAFKA_BOOTSTRAP_SERVERS": "kafka:9092",
        "KAFKA_TOPIC": "my-topic",
        "SECURITY_JWT_SECRET_KEY": "custom-prod-secret",
        "SECURITY_RATE_LIMIT_REQUESTS": "120",
        "SECURITY_MAX_DOCUMENT_CHARS": "50000",
    }
    with mock.patch.dict(os.environ, env_vars):
        settings = Settings(
            aws=AWSSettings(),
            kafka=KafkaSettings(),
            security=SecuritySettings(),
        )
        assert settings.aws.region == "us-west-2"
        assert settings.aws.s3_bucket == "my-test-bucket"
        assert settings.aws.access_key_id == "test-key"
        assert settings.aws.secret_access_key == "test-secret"
        assert settings.kafka.bootstrap_servers == "kafka:9092"
        assert settings.kafka.topic == "my-topic"
        assert settings.security.jwt_secret_key == "custom-prod-secret"
        assert settings.security.rate_limit_requests == 120
        assert settings.security.max_document_chars == 50000
