from abc import ABC, abstractmethod
from typing import Any


class LoggerPort(ABC):

    @abstractmethod
    def info(self, message: str, extra: dict[str, Any] | None = None) -> None:
        pass

    @abstractmethod
    def error(self, message: str, extra: dict[str, Any] | None = None) -> None:
        pass

    @abstractmethod
    def warning(self, message: str, extra: dict[str, Any] | None = None) -> None:
        pass

    @abstractmethod
    def debug(self, message: str, extra: dict[str, Any] | None = None) -> None:
        pass
