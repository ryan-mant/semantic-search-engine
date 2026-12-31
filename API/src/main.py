from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from confluent_kafka import Producer
from fastapi import FastAPI
from motor.motor_asyncio import AsyncIOMotorClient
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

from src.infrastructure.adapters.fastapi.routes import router
from src.infrastructure.adapters.logging.stdout_logger import StdoutJsonLogger
from src.infrastructure.config.settings import Settings
from src.infrastructure.observability import (
    PrometheusMetricsMiddleware,
    configure_telemetry,
)

settings = Settings()


def _build_mongo_uri(settings: Settings) -> str:
    mongo = settings.mongo
    if mongo.username and mongo.password:
        return (
            f"mongodb://{mongo.username}:{mongo.password}"
            f"@{mongo.uri.split('://')[-1]}"
        )
    return mongo.uri


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    import chromadb
    from sentence_transformers import SentenceTransformer

    mongo_uri = _build_mongo_uri(settings)
    mongo_client: AsyncIOMotorClient = AsyncIOMotorClient(mongo_uri)
    app.state.db = mongo_client[settings.mongo.database]
    app.state.kafka_producer = Producer(
        {
            "bootstrap.servers": settings.kafka.bootstrap_servers,
            "acks": settings.kafka.acks,
            "enable.idempotence": settings.kafka.enable_idempotence,
            "compression.type": settings.kafka.compression_type,
            "linger.ms": settings.kafka.linger_ms,
            "batch.size": settings.kafka.batch_size,
            "delivery.timeout.ms": settings.kafka.delivery_timeout_ms,
            "max.in.flight.requests.per.connection": (
                settings.kafka.max_in_flight_requests_per_connection
            ),
        }
    )
    app.state.settings = settings
    app.state.logger = StdoutJsonLogger(service_name=settings.telemetry.service_name)
    configure_telemetry(settings)

    app.state.chroma_client = chromadb.HttpClient(
        host=settings.chroma.host,
        port=settings.chroma.port
    )
    app.state.embedding_model = SentenceTransformer("all-MiniLM-L6-v2")
    from src.infrastructure.adapters.aws.s3 import S3StorageAdapter
    app.state.storage_adapter = S3StorageAdapter(settings)

    yield

    app.state.kafka_producer.flush(timeout=5)
    mongo_client.close()


configure_telemetry(settings)

app = FastAPI(
    title="Document Ingestion & Semantic Search API",
    description="API for document ingestion and semantic search.",
    version="0.1.0",
    lifespan=lifespan,
)
app.state.logger = StdoutJsonLogger(service_name=settings.telemetry.service_name)

if settings.telemetry.enable_metrics:
    app.add_middleware(PrometheusMetricsMiddleware)

app.include_router(router)
FastAPIInstrumentor.instrument_app(app)
