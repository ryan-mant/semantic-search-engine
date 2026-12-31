import io
import logging
import uuid
from typing import Any

from src.domain.entities.document import Document
from src.domain.exceptions import DocumentIngestionError, DomainError
from src.domain.ports.document_repository import DocumentRepository
from src.domain.ports.event_publisher import EventPublisher
from src.domain.ports.storage import StoragePort

logger = logging.getLogger(__name__)


class IngestDocumentUseCase:
    def __init__(
        self,
        document_repository: DocumentRepository,
        event_publisher: EventPublisher,
        storage_port: StoragePort,
    ) -> None:
        self._document_repository = document_repository
        self._event_publisher = event_publisher
        self._storage_port = storage_port

    async def _compensate_storage(self, key: str) -> None:
        try:
            await self._storage_port.delete(key)
        except Exception as comp_err:
            logger.warning(
                "Storage compensation failed for key '%s': %s", key, comp_err
            )

    async def _compensate_repository(self, document_id: str, error: Exception) -> None:
        try:
            await self._document_repository.update_status(
                document_id,
                "FAILED",
                error=f"Event publishing failed: {error}",
            )
        except Exception as comp_err:
            logger.warning(
                "Repository compensation failed for document '%s': %s",
                document_id,
                comp_err,
            )

    async def execute(self, content: str, metadata: dict[str, Any]) -> Document:
        document_id = str(uuid.uuid4())
        key = f"raw/{document_id}.txt"
        uploaded_to_storage = False
        saved_in_repository = False

        try:
            stream = io.BytesIO(content.encode("utf-8"))
            storage_url = await self._storage_port.upload_stream(stream, key)
            uploaded_to_storage = True

            final_metadata = metadata.copy()
            final_metadata["storage_url"] = storage_url

            document = Document(
                id=document_id,
                content=content,
                metadata=final_metadata,
            )

            await self._document_repository.save(document)
            saved_in_repository = True

            await self._event_publisher.publish_document_created(document)
            return document
        except DomainError as e:
            if saved_in_repository:
                await self._compensate_repository(document_id, e)
            elif uploaded_to_storage:
                await self._compensate_storage(key)
            raise DocumentIngestionError(f"Document ingestion failed: {e}") from e
        except Exception as e:
            if saved_in_repository:
                await self._compensate_repository(document_id, e)
            elif uploaded_to_storage:
                await self._compensate_storage(key)
            raise DocumentIngestionError(
                f"An unexpected error occurred during document ingestion: {e}"
            ) from e
