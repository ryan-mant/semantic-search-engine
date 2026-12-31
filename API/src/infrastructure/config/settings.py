from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class MongoSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix='MONGO_')

    uri: str = "mongodb://localhost:27017"
    database: str = "ingestion_engine"
    username: str | None = None
    password: str | None = None


class AWSSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix='AWS_')

    access_key_id: str | None = None
    secret_access_key: str | None = None
    session_token: str | None = None
    region: str = "us-east-1"
    s3_bucket: str | None = None
    cloudwatch_log_group: str | None = None
    cloudwatch_log_stream: str | None = None
    endpoint_url: str | None = None


class KafkaSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix='KAFKA_')

    bootstrap_servers: str = "localhost:9092"
    topic: str = "document-events"
    acks: str = "all"
    enable_idempotence: bool = True
    compression_type: str = "lz4"
    linger_ms: int = 10
    batch_size: int = 32768
    delivery_timeout_ms: int = 120000
    max_in_flight_requests_per_connection: int = 5


class ChromaSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix='CHROMA_')

    host: str = "localhost"
    port: int = 8000
    collection_name: str = "documents"


class SecuritySettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix='SECURITY_')

    jwt_secret_key: str = "change-me-in-production-min-32-bytes-secret"
    jwt_algorithm: str = "HS256"
    jwt_issuer: str = "motor-ingestao-busca"
    auth_enabled: bool = True
    rate_limit_requests: int = 60
    rate_limit_window_seconds: int = 60
    max_document_chars: int = 200_000


class TelemetrySettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix='OTEL_')

    service_name: str = "motor-ingestao-api"
    exporter_otlp_endpoint: str | None = None
    enable_metrics: bool = True


class Settings(BaseSettings):
    mongo: MongoSettings = Field(default_factory=MongoSettings)
    aws: AWSSettings = Field(default_factory=AWSSettings)
    kafka: KafkaSettings = Field(default_factory=KafkaSettings)
    chroma: ChromaSettings = Field(default_factory=ChromaSettings)
    security: SecuritySettings = Field(default_factory=SecuritySettings)
    telemetry: TelemetrySettings = Field(default_factory=TelemetrySettings)