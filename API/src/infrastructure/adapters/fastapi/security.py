import asyncio
import math
import time
from collections import defaultdict, deque
from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import jwt
from fastapi import Depends, HTTPException, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from src.infrastructure.config.settings import Settings

_bearer_scheme = HTTPBearer(auto_error=False)


@dataclass(frozen=True)
class TokenPayload:
    sub: str
    scopes: tuple[str, ...]


class InMemoryRateLimiter:
    """Bounded sliding-window rate limiter keyed by subject or client IP."""

    def __init__(
        self,
        max_requests: int,
        window_seconds: int,
        max_keys: int = 50_000,
    ) -> None:
        self._max_requests = max_requests
        self._window_seconds = window_seconds
        self._max_keys = max_keys
        self._requests: dict[str, deque[float]] = defaultdict(deque)
        self._lock = asyncio.Lock()

    def _evict_expired(self, cutoff: float) -> None:
        stale_keys = [
            k for k, bucket in self._requests.items()
            if not bucket or bucket[-1] <= cutoff
        ]
        for k in stale_keys:
            del self._requests[k]

    async def check(self, key: str) -> tuple[bool, int]:
        now = time.monotonic()
        cutoff = now - self._window_seconds

        async with self._lock:
            if len(self._requests) >= self._max_keys and key not in self._requests:
                self._evict_expired(cutoff)
                if len(self._requests) >= self._max_keys:
                    oldest_key = next(iter(self._requests))
                    del self._requests[oldest_key]

            bucket = self._requests.get(key)
            if bucket is not None:
                while bucket and bucket[0] <= cutoff:
                    bucket.popleft()
                if not bucket:
                    del self._requests[key]
                    bucket = None

            if bucket is None:
                bucket = deque()
                self._requests[key] = bucket

            if len(bucket) >= self._max_requests:
                retry_after = max(1, math.ceil(bucket[0] + self._window_seconds - now))
                return False, retry_after

            bucket.append(now)
            return True, 0


def _get_settings_from_request(request: Request) -> Settings:
    settings: Settings | None = getattr(request.app.state, "settings", None)
    if settings is None:
        settings = Settings()
        request.app.state.settings = settings
    return settings


def _get_rate_limiter(request: Request, settings: Settings) -> InMemoryRateLimiter:
    limiter: InMemoryRateLimiter | None = getattr(request.app.state, "rate_limiter", None)
    if limiter is None:
        limiter = InMemoryRateLimiter(
            max_requests=settings.security.rate_limit_requests,
            window_seconds=settings.security.rate_limit_window_seconds,
        )
        request.app.state.rate_limiter = limiter
    return limiter


def create_access_token(
    subject: str,
    scopes: list[str],
    secret_key: str,
    algorithm: str = "HS256",
    issuer: str = "motor-ingestao-busca",
    expires_delta: timedelta = timedelta(hours=1),
) -> str:
    now = datetime.now(UTC)
    payload = {
        "sub": subject,
        "scopes": scopes,
        "iss": issuer,
        "iat": now,
        "exp": now + expires_delta,
    }
    return jwt.encode(payload, secret_key, algorithm=algorithm)


def require_scopes(
    *required_scopes: str,
) -> Callable[..., Coroutine[None, None, TokenPayload]]:
    async def _dependency(
        request: Request,
        credentials: HTTPAuthorizationCredentials | None = Depends(_bearer_scheme),
    ) -> TokenPayload:
        settings = _get_settings_from_request(request)
        sec = settings.security

        if not sec.auth_enabled:
            payload = TokenPayload(sub="anonymous", scopes=tuple(required_scopes))
        else:
            if credentials is None or credentials.scheme.lower() != "bearer":
                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    detail="Missing or invalid authentication credentials",
                    headers={"WWW-Authenticate": "Bearer"},
                )

            try:
                decoded = jwt.decode(
                    credentials.credentials,
                    sec.jwt_secret_key,
                    algorithms=[sec.jwt_algorithm],
                    issuer=sec.jwt_issuer,
                    options={"require": ["exp", "sub", "iss"]},
                )
            except jwt.ExpiredSignatureError as exc:
                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    detail="Token expired",
                    headers={"WWW-Authenticate": "Bearer"},
                ) from exc
            except jwt.InvalidTokenError as exc:
                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    detail="Invalid authentication token",
                    headers={"WWW-Authenticate": "Bearer"},
                ) from exc

            raw_scopes = decoded.get("scopes", [])
            if not isinstance(raw_scopes, list):
                raw_scopes = []
            token_scopes = tuple(str(s) for s in raw_scopes)

            if any(scope not in token_scopes for scope in required_scopes):
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail="Insufficient permissions",
                )

            payload = TokenPayload(sub=str(decoded["sub"]), scopes=token_scopes)

        client_ip = request.client.host if request.client else "unknown"
        rate_key = f"{payload.sub}:{client_ip}"
        limiter = _get_rate_limiter(request, settings)
        allowed, retry_after = await limiter.check(rate_key)
        if not allowed:
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail="Rate limit exceeded",
                headers={"Retry-After": str(retry_after)},
            )

        return payload

    return _dependency
