from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any


@dataclass(frozen=True)
class Document:
    content: str
    metadata: dict[str, Any]
    id: str | None = None
    status: str = "PENDING"
    created_at: datetime = field(default_factory=lambda: datetime.now(UTC))
