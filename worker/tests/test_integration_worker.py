import asyncio
import json
import uuid

import chromadb
import pytest
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from motor.motor_asyncio import AsyncIOMotorClient
from testcontainers.community.kafka import KafkaContainer
from testcontainers.community.mongodb import MongoDbContainer
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import LogMessageWaitStrategy

from main import ConsoleJsonLogger, KafkaMessageConsumer, WorkerKafkaSettings, WorkerSettings
from src.domain.entities.document import Document
from src.domain.ports.embedding import EmbeddingPort
from src.infrastructure.adapters.chroma.vector_store import ChromaVectorStoreAdapter
from src.infrastructure.adapters.mongodb.repository import MongoDocumentRepository


class DeterministicEmbeddingAdapter(EmbeddingPort):
    """Lightweight deterministic embedding adapter for container integration tests."""

    async def generate(self, text: str) -> list[float]:
        seed = float((sum(ord(c) for c in text) % 97) + 1) / 100.0
        return [seed] * 384

    async def generate_batch(self, texts: list[str]) -> list[list[float]]:
        return [await self.generate(t) for t in texts]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_worker_end_to_end_with_testcontainers() -> None:
    with (
        KafkaContainer("confluentinc/cp-kafka:7.6.0") as kafka,
        MongoDbContainer("mongo:7.0") as mongo,
        DockerContainer("chromadb/chroma:latest")
        .with_exposed_ports(8000)
        .waiting_for(LogMessageWaitStrategy("Connect to Chroma at:")) as chroma,
    ):

        bootstrap_servers = kafka.get_bootstrap_server()
        topic = f"document-events-{uuid.uuid4().hex[:8]}"
        dlq_topic = f"{topic}-dlq"

        admin = AdminClient({"bootstrap.servers": bootstrap_servers})
        admin.create_topics([NewTopic(topic, 1, 1), NewTopic(dlq_topic, 1, 1)])

        mongo_client = AsyncIOMotorClient(mongo.get_connection_url())
        db = mongo_client["ingestion_integration_test"]
        repository = MongoDocumentRepository(db)

        chroma_client = chromadb.HttpClient(
            host=chroma.get_container_host_ip(),
            port=int(chroma.get_exposed_port(8000)),
        )
        vector_store = ChromaVectorStoreAdapter(chroma_client, collection_name="it_docs")

        doc_id = str(uuid.uuid4())
        poison_id = str(uuid.uuid4())
        await repository.save(Document(id=doc_id, content="hello semantic world", metadata={"env": "it"}))
        await repository.save(Document(id=poison_id, content="bad payload", metadata={}))

        producer = Producer({"bootstrap.servers": bootstrap_servers})
        producer.produce(
            topic=topic,
            key=doc_id,
            value=json.dumps({"id": doc_id, "content": "hello semantic world", "metadata": {"env": "it"}}),
            headers=[("traceparent", b"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")],
        )
        producer.produce(topic=topic, key=poison_id, value=b"{invalid-json")
        producer.flush(10)

        settings = WorkerSettings(
            kafka=WorkerKafkaSettings(
                bootstrap_servers=bootstrap_servers,
                topic=topic,
                dlq_topic=dlq_topic,
                group_id=f"it-group-{uuid.uuid4().hex[:6]}",
                auto_offset_reset="earliest",
                batch_size=10,
                batch_timeout=0.5,
            )
        )
        consumer_client = Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": settings.kafka.group_id,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )
        dlq_producer = Producer({"bootstrap.servers": bootstrap_servers})
        worker = KafkaMessageConsumer(
            consumer=consumer_client,
            settings=settings,
            logger=ConsoleJsonLogger(),
            repository=repository,
            embedding_port=DeterministicEmbeddingAdapter(),
            vector_store=vector_store,
            dlq_producer=dlq_producer,
        )

        task = asyncio.create_task(worker.start())
        try:
            for _ in range(30):
                stored = await repository.get_by_id(doc_id)
                poison_stored = await repository.get_by_id(poison_id)
                if stored and stored.status == "INDEXED" and poison_stored and poison_stored.status == "FAILED":
                    break
                await asyncio.sleep(0.5)
        finally:
            worker.stop()
            await asyncio.wait_for(task, timeout=10)
            mongo_client.close()

        stored = await AsyncIOMotorClient(mongo.get_connection_url())["ingestion_integration_test"]["documents"].find_one({"_id": doc_id})
        assert stored is not None
        assert stored["status"] == "INDEXED"

        dlq_consumer = Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": f"dlq-check-{uuid.uuid4().hex[:6]}",
                "auto.offset.reset": "earliest",
            }
        )
        dlq_consumer.subscribe([dlq_topic])
        dlq_msg = dlq_consumer.poll(timeout=10.0)
        dlq_consumer.close()
        assert dlq_msg is not None
        assert dlq_msg.error() is None
        assert poison_id in dlq_msg.value().decode("utf-8")
