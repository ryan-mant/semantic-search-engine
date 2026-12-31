import asyncio
import json
import random
import signal
import sys
import time
from datetime import UTC, datetime
from typing import Any

from confluent_kafka import Consumer, KafkaError, Message, Producer, TopicPartition
from opentelemetry import propagate, trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from pydantic import BaseModel, Field

from src.domain.entities.document import Document
from src.domain.ports.document_repository import DocumentRepository
from src.domain.ports.embedding import EmbeddingPort
from src.domain.ports.logger import LoggerPort
from src.domain.ports.vector_store import VectorStorePort
from src.infrastructure.adapters.chroma.vector_store import ChromaVectorStoreAdapter
from src.infrastructure.adapters.embeddings.sentence_transformer import (
    SentenceTransformerEmbeddingAdapter,
)
from src.infrastructure.adapters.mongodb.repository import MongoDocumentRepository
from src.infrastructure.config.settings import KafkaSettings, Settings


class WorkerKafkaSettings(KafkaSettings):
    group_id: str = "document-worker-group"
    auto_offset_reset: str = "earliest"
    dlq_topic: str = "document-events-dlq"
    batch_size: int = 16
    batch_timeout: float = 0.5
    max_poll_interval_ms: int = 300000
    session_timeout_ms: int = 45000
    heartbeat_interval_ms: int = 3000
    fetch_min_bytes: int = 16384
    fetch_wait_max_ms: int = 500
    partition_assignment_strategy: str = "cooperative-sticky"
    group_instance_id: str | None = None


class WorkerSettings(Settings):
    kafka: WorkerKafkaSettings = Field(default_factory=WorkerKafkaSettings)
    metrics_port: int = 9100


tracer = trace.get_tracer(__name__)

WORKER_BATCHES_TOTAL = Counter(
    "worker_batches_total",
    "Total Kafka batches processed by worker",
    ["status"],
)
WORKER_DOCUMENTS_INDEXED_TOTAL = Counter(
    "worker_documents_indexed_total",
    "Total documents indexed by worker",
)
WORKER_DLQ_MESSAGES_TOTAL = Counter(
    "worker_dlq_messages_total",
    "Total poison pill messages sent to DLQ",
)
WORKER_BATCH_SIZE = Histogram(
    "worker_batch_size",
    "Number of valid documents per processed batch",
)
WORKER_BATCH_DURATION_SECONDS = Histogram(
    "worker_batch_duration_seconds",
    "Duration of batch processing in seconds",
)
WORKER_KAFKA_CONSUMER_LAG = Gauge(
    "worker_kafka_consumer_lag",
    "Estimated Kafka consumer lag per topic and partition",
    ["topic", "partition"],
)


class DocumentMessageDTO(BaseModel):
    id: str | None = None
    content: str
    metadata: dict[str, Any] = Field(default_factory=dict)
    created_at: str | None = None


class ConsoleJsonLogger(LoggerPort):
    def _log(
        self, level: str, message: str, extra: dict[str, Any] | None = None
    ) -> None:
        log_payload: dict[str, Any] = {
            "timestamp": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            "level": level,
            "message": message,
            "extra": extra or {},
        }
        span = trace.get_current_span()
        ctx = span.get_span_context()
        if ctx is not None and ctx.is_valid:
            log_payload["trace_id"] = format(ctx.trace_id, "032x")
            log_payload["span_id"] = format(ctx.span_id, "016x")
        sys.stdout.write(json.dumps(log_payload) + "\n")
        sys.stdout.flush()

    def info(self, message: str, extra: dict[str, Any] | None = None) -> None:
        self._log("INFO", message, extra)

    def error(self, message: str, extra: dict[str, Any] | None = None) -> None:
        self._log("ERROR", message, extra)

    def warning(self, message: str, extra: dict[str, Any] | None = None) -> None:
        self._log("WARNING", message, extra)

    def debug(self, message: str, extra: dict[str, Any] | None = None) -> None:
        self._log("DEBUG", message, extra)


class KafkaMessageConsumer:
    def __init__(
        self,
        consumer: Consumer,
        settings: WorkerSettings,
        logger: LoggerPort,
        repository: DocumentRepository,
        embedding_port: EmbeddingPort,
        vector_store: VectorStorePort,
        dlq_producer: Producer | None = None,
    ) -> None:
        self._consumer = consumer
        self._settings = settings
        self._logger = logger
        self._repository = repository
        self._embedding_port = embedding_port
        self._vector_store = vector_store
        self._dlq_producer = dlq_producer
        self._running = False

    def _extract_doc_id_from_raw(self, msg: Message) -> str | None:
        try:
            key_bytes = msg.key()
            if isinstance(key_bytes, bytes) and key_bytes:
                return key_bytes.decode("utf-8")
            if isinstance(key_bytes, str) and key_bytes:
                return key_bytes
        except Exception:
            pass

        try:
            payload_bytes = msg.value()
            if isinstance(payload_bytes, bytes) and payload_bytes:
                data = json.loads(payload_bytes.decode("utf-8"))
                if isinstance(data, dict) and isinstance(data.get("id"), str):
                    return data["id"]
        except Exception:
            pass
        return None

    async def _handle_poison_pill(self, msg: Message, error: Exception) -> None:
        doc_id = self._extract_doc_id_from_raw(msg)
        if doc_id:
            try:
                await self._repository.update_status(
                    doc_id, "FAILED", error=f"Invalid message format: {error}"
                )
            except Exception as repo_err:
                self._logger.warning(
                    f"Failed to update status to FAILED for poison pill {doc_id}: {repo_err}"
                )

        if self._dlq_producer is not None:
            try:
                raw_val = msg.value()
                dlq_payload = json.dumps(
                    {
                        "document_id": doc_id,
                        "error": str(error),
                        "partition": msg.partition(),
                        "offset": msg.offset(),
                        "raw_payload": (
                            raw_val.decode("utf-8", errors="replace")
                            if isinstance(raw_val, bytes)
                            else str(raw_val)
                        ),
                        "failed_at": datetime.now(UTC).isoformat(),
                    }
                )
                self._dlq_producer.produce(
                    topic=self._settings.kafka.dlq_topic,
                    key=doc_id,
                    value=dlq_payload,
                )
                self._dlq_producer.poll(0)
                WORKER_DLQ_MESSAGES_TOTAL.inc()
            except Exception as dlq_err:
                self._logger.warning(f"Failed to publish poison pill to DLQ: {dlq_err}")

    def _extract_trace_context(self, batch: list[tuple[Message, Document]]) -> Any:
        for msg, _ in batch:
            raw_headers = msg.headers() if callable(getattr(msg, "headers", None)) else None
            if isinstance(raw_headers, (list, tuple)):
                carrier: dict[str, str] = {}
                for item in raw_headers:
                    if not isinstance(item, (list, tuple)) or len(item) != 2:
                        continue
                    key, val = item
                    if isinstance(val, bytes):
                        carrier[str(key)] = val.decode("utf-8", errors="ignore")
                    elif val is not None:
                        carrier[str(key)] = str(val)
                if carrier:
                    return propagate.extract(carrier)
        return None

    def _update_consumer_lag(self, batch: list[tuple[Message, Document]]) -> None:
        latest_offsets: dict[tuple[str, int], int] = {}
        for msg, _ in batch:
            raw_topic = msg.topic()
            topic = raw_topic if isinstance(raw_topic, str) else self._settings.kafka.topic
            partition = msg.partition()
            offset = msg.offset()
            if isinstance(partition, int) and isinstance(offset, int):
                key = (topic, partition)
                if key not in latest_offsets or offset > latest_offsets[key]:
                    latest_offsets[key] = offset

        for (topic, partition), offset in latest_offsets.items():
            try:
                watermarks = self._consumer.get_watermark_offsets(
                    TopicPartition(topic, partition),
                    timeout=0.5,
                    cached=False,
                )
                if isinstance(watermarks, tuple) and len(watermarks) == 2:
                    _, high = watermarks
                    if isinstance(high, int) and high >= 0:
                        lag = max(0, high - (offset + 1))
                        WORKER_KAFKA_CONSUMER_LAG.labels(
                            topic=topic,
                            partition=str(partition),
                        ).set(lag)
            except Exception:
                pass

    def _rewind_batch(self, batch: list[tuple[Message, Document]]) -> None:
        earliest_by_partition: dict[tuple[str, int], int] = {}
        for msg, _ in batch:
            raw_topic = msg.topic()
            topic = raw_topic if isinstance(raw_topic, str) else self._settings.kafka.topic
            partition = msg.partition()
            offset = msg.offset()
            if isinstance(partition, int) and isinstance(offset, int):
                key = (topic, partition)
                if key not in earliest_by_partition or offset < earliest_by_partition[key]:
                    earliest_by_partition[key] = offset

        for (topic, partition), offset in earliest_by_partition.items():
            try:
                self._consumer.seek(TopicPartition(topic, partition, offset))
            except Exception:
                pass

    async def start(self) -> None:
        self._logger.info(
            "Starting Kafka consumer",
            {
                "topic": self._settings.kafka.topic,
                "batch_size": self._settings.kafka.batch_size,
            },
        )
        self._consumer.subscribe([self._settings.kafka.topic])
        self._running = True

        loop = asyncio.get_running_loop()
        consecutive_failures = 0
        try:
            while self._running:
                msgs = await loop.run_in_executor(
                    None,
                    lambda: self._consumer.consume(
                        num_messages=self._settings.kafka.batch_size,
                        timeout=self._settings.kafka.batch_timeout,
                    ),
                )
                if not msgs:
                    continue

                valid_batch: list[tuple[Message, Document]] = []
                last_msg_to_commit: Message | None = None

                for msg in msgs:
                    msg_err = msg.error()
                    if msg_err is not None:
                        if msg_err.code() == KafkaError._PARTITION_EOF:
                            continue
                        self._logger.error(
                            f"Kafka error: {msg_err}",
                            {"code": msg_err.code()},
                        )
                        continue

                    try:
                        doc = self._parse_message(msg)
                        if doc:
                            valid_batch.append((msg, doc))
                            last_msg_to_commit = msg
                    except (json.JSONDecodeError, ValueError, TypeError) as e:
                        self._logger.error(
                            "Invalid message format (poison pill), skipping",
                            {
                                "error": str(e),
                                "partition": msg.partition(),
                                "offset": msg.offset(),
                            },
                        )
                        await self._handle_poison_pill(msg, e)
                        last_msg_to_commit = msg

                if not valid_batch:
                    if last_msg_to_commit is not None:
                        await asyncio.to_thread(
                            self._consumer.commit,
                            message=last_msg_to_commit,
                            asynchronous=False,
                        )
                    continue

                try:
                    batch_start = time.perf_counter()
                    parent_ctx = self._extract_trace_context(valid_batch)
                    with tracer.start_as_current_span(
                        "kafka.consume_batch", context=parent_ctx
                    ) as span:
                        span.set_attribute("messaging.system", "kafka")
                        span.set_attribute("messaging.batch.size", len(valid_batch))
                        await self._process_batch(valid_batch)

                    WORKER_BATCH_SIZE.observe(len(valid_batch))
                    WORKER_BATCH_DURATION_SECONDS.observe(time.perf_counter() - batch_start)
                    WORKER_BATCHES_TOTAL.labels(status="success").inc()
                    WORKER_DOCUMENTS_INDEXED_TOTAL.inc(len(valid_batch))
                    await asyncio.to_thread(self._update_consumer_lag, valid_batch)

                    commit_target = last_msg_to_commit or valid_batch[-1][0]
                    await asyncio.to_thread(
                        self._consumer.commit,
                        message=commit_target,
                        asynchronous=False,
                    )
                    consecutive_failures = 0
                except Exception as e:
                    consecutive_failures += 1
                    WORKER_BATCHES_TOTAL.labels(status="transient_error").inc()
                    backoff_seconds = min(30.0, float(2 ** min(consecutive_failures - 1, 5)))
                    jitter = random.uniform(0.0, 0.5)
                    self._logger.error(
                        "Transient error processing batch (offsets NOT committed)",
                        {
                            "error": str(e),
                            "batch_size": len(valid_batch),
                            "retry_backoff_seconds": round(backoff_seconds + jitter, 2),
                        },
                    )
                    await asyncio.to_thread(self._rewind_batch, valid_batch)
                    await asyncio.sleep(backoff_seconds + jitter)
        finally:
            self.stop()

    def _parse_message(self, msg: Message) -> Document | None:
        payload_bytes = msg.value()
        if not payload_bytes:
            self._logger.warning("Empty payload received")
            return None

        payload_str = payload_bytes.decode("utf-8")
        data = json.loads(payload_str)

        dto = DocumentMessageDTO(**data)

        created_at = datetime.now(UTC)
        if dto.created_at:
            try:
                created_at = datetime.fromisoformat(
                    dto.created_at.replace("Z", "+00:00")
                )
            except ValueError:
                pass

        return Document(
            id=dto.id,
            content=dto.content,
            metadata=dto.metadata,
            status="INDEXED",
            created_at=created_at,
        )

    async def _process_batch(
        self, batch: list[tuple[Message, Document]]
    ) -> None:
        documents = [doc for _, doc in batch]
        texts = [doc.content for doc in documents]

        vectors = await self._embedding_port.generate_batch(texts)

        doc_ids: list[str] = []
        metadatas: list[dict[str, Any]] = []

        for doc in documents:
            doc_id = doc.id or ""
            doc_ids.append(doc_id)

            chroma_metadata: dict[str, Any] = {
                "content": doc.content,
            }
            for k, v in doc.metadata.items():
                if isinstance(v, (str, int, float, bool)):
                    chroma_metadata[k] = v
                else:
                    chroma_metadata[k] = str(v)
            metadatas.append(chroma_metadata)

        await self._vector_store.upsert_batch(
            doc_ids=doc_ids,
            vectors=vectors,
            metadatas=metadatas,
        )

        async def _persist_status(doc: Document) -> None:
            if doc.id:
                await self._repository.update_status(doc.id, "INDEXED")
            else:
                await self._repository.save(doc)

        await asyncio.gather(*(_persist_status(doc) for doc in documents))

        for doc in documents:
            self._logger.info(
                "Document processed successfully",
                extra={
                    "document": {
                        "id": doc.id,
                        "content_length": len(doc.content),
                        "metadata": doc.metadata,
                        "created_at": doc.created_at.isoformat(),
                    }
                },
            )

    def stop(self) -> None:
        self._running = False
        try:
            if self._dlq_producer is not None:
                self._dlq_producer.flush(timeout=5)
        except Exception:
            pass
        try:
            self._consumer.close()
        except Exception:
            pass
        self._logger.info("Kafka consumer stopped")


def _build_mongo_uri(settings: Settings) -> str:
    mongo = settings.mongo
    if mongo.username and mongo.password:
        return (
            f"mongodb://{mongo.username}:{mongo.password}"
            f"@{mongo.uri.split('://')[-1]}"
        )
    return mongo.uri


async def start_observability_server(port: int) -> asyncio.AbstractServer:
    """Lightweight HTTP server exposing /health and /metrics for Prometheus."""

    async def handle_client(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            request_line = await asyncio.wait_for(reader.readline(), timeout=2.0)
            parts = request_line.decode("utf-8", errors="ignore").split()
            path = parts[1] if len(parts) >= 2 else "/"

            if path == "/metrics":
                body = generate_latest()
                content_type = CONTENT_TYPE_LATEST
                status_line = "HTTP/1.1 200 OK"
            elif path in ("/health", "/health/live"):
                body = b'{"status":"alive"}'
                content_type = "application/json"
                status_line = "HTTP/1.1 200 OK"
            else:
                body = b'{"detail":"Not Found"}'
                content_type = "application/json"
                status_line = "HTTP/1.1 404 Not Found"

            headers = (
                f"{status_line}\r\n"
                f"Content-Type: {content_type}\r\n"
                f"Content-Length: {len(body)}\r\n"
                "Connection: close\r\n\r\n"
            ).encode()
            writer.write(headers + body)
            await writer.drain()
        except Exception:
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    return await asyncio.start_server(handle_client, "0.0.0.0", port)


async def main() -> None:
    import chromadb
    from motor.motor_asyncio import AsyncIOMotorClient
    from sentence_transformers import SentenceTransformer

    settings = WorkerSettings()
    trace.set_tracer_provider(
        TracerProvider(resource=Resource.create({"service.name": "motor-ingestao-worker"}))
    )
    logger = ConsoleJsonLogger()

    conf: dict[str, Any] = {
        "bootstrap.servers": settings.kafka.bootstrap_servers,
        "group.id": settings.kafka.group_id,
        "auto.offset.reset": settings.kafka.auto_offset_reset,
        "enable.auto.commit": False,
        "max.poll.interval.ms": settings.kafka.max_poll_interval_ms,
        "session.timeout.ms": settings.kafka.session_timeout_ms,
        "heartbeat.interval.ms": settings.kafka.heartbeat_interval_ms,
        "fetch.min.bytes": settings.kafka.fetch_min_bytes,
        "fetch.wait.max.ms": settings.kafka.fetch_wait_max_ms,
        "partition.assignment.strategy": settings.kafka.partition_assignment_strategy,
    }
    if settings.kafka.group_instance_id:
        conf["group.instance.id"] = settings.kafka.group_instance_id

    try:
        consumer_instance = Consumer(conf)
        dlq_producer = Producer(
            {
                "bootstrap.servers": settings.kafka.bootstrap_servers,
                "acks": "all",
                "enable.idempotence": True,
            }
        )
    except Exception as e:
        logger.error(f"Failed to initialize confluent-kafka consumer: {e}")
        sys.exit(1)

    mongo_uri = _build_mongo_uri(settings)
    mongo_client: AsyncIOMotorClient = AsyncIOMotorClient(mongo_uri)
    db = mongo_client[settings.mongo.database]
    repository = MongoDocumentRepository(db)

    embedding_model = SentenceTransformer("all-MiniLM-L6-v2")
    embedding_port = SentenceTransformerEmbeddingAdapter(embedding_model)

    chroma_client = chromadb.HttpClient(
        host=settings.chroma.host,
        port=settings.chroma.port
    )
    vector_store = ChromaVectorStoreAdapter(
        chroma_client,
        settings.chroma.collection_name
    )

    consumer = KafkaMessageConsumer(
        consumer=consumer_instance,
        settings=settings,
        logger=logger,
        repository=repository,
        embedding_port=embedding_port,
        vector_store=vector_store,
        dlq_producer=dlq_producer,
    )

    def handle_shutdown(signum: int, frame: Any) -> None:
        consumer.stop()

    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    metrics_server = await start_observability_server(settings.metrics_port)
    try:
        await consumer.start()
    finally:
        metrics_server.close()
        await metrics_server.wait_closed()
        mongo_client.close()


if __name__ == "__main__":
    asyncio.run(main())

