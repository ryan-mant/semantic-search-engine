import json
import sys
from datetime import UTC, datetime
from typing import Any

from opentelemetry import trace

from src.domain.ports.logger import LoggerPort


class StdoutJsonLogger(LoggerPort):
    """Non-blocking structured JSON logger writing to stdout (12-Factor)."""

    def __init__(self, service_name: str = "motor-ingestao-api") -> None:
        self._service_name = service_name

    def _emit(
        self, level: str, message: str, extra: dict[str, Any] | None = None
    ) -> None:
        payload: dict[str, Any] = {
            "timestamp": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            "level": level,
            "service": self._service_name,
            "message": message,
            "extra": extra or {},
        }
        span = trace.get_current_span()
        ctx = span.get_span_context()
        if ctx is not None and ctx.is_valid:
            payload["trace_id"] = format(ctx.trace_id, "032x")
            payload["span_id"] = format(ctx.span_id, "016x")

        sys.stdout.write(json.dumps(payload) + "\n")
        sys.stdout.flush()

    def info(self, message: str, extra: dict[str, Any] | None = None) -> None:
        self._emit("INFO", message, extra)

    def error(self, message: str, extra: dict[str, Any] | None = None) -> None:
        self._emit("ERROR", message, extra)

    def warning(self, message: str, extra: dict[str, Any] | None = None) -> None:
        self._emit("WARNING", message, extra)

    def debug(self, message: str, extra: dict[str, Any] | None = None) -> None:
        self._emit("DEBUG", message, extra)
