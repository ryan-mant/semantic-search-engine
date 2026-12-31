from datetime import timedelta

import pytest
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient

from src.infrastructure.adapters.fastapi.security import (
    InMemoryRateLimiter,
    TokenPayload,
    create_access_token,
    require_scopes,
)
from src.infrastructure.config.settings import SecuritySettings, Settings


def _create_secured_app(rate_limit_requests: int = 10) -> tuple[FastAPI, Settings]:
    app = FastAPI()
    settings = Settings(
        security=SecuritySettings(
            jwt_secret_key="test-secret-key-at-least-32-bytes-long",
            rate_limit_requests=rate_limit_requests,
            rate_limit_window_seconds=60,
        )
    )
    app.state.settings = settings

    @app.get("/protected")
    async def protected(
        token: TokenPayload = Depends(require_scopes("documents:read")),
    ) -> dict[str, object]:
        return {"sub": token.sub, "scopes": list(token.scopes)}

    return app, settings


def test_missing_token_returns_401() -> None:
    app, _ = _create_secured_app()
    client = TestClient(app)

    response = client.get("/protected")
    assert response.status_code == 401


def test_invalid_token_returns_401() -> None:
    app, _ = _create_secured_app()
    client = TestClient(app)

    response = client.get("/protected", headers={"Authorization": "Bearer invalid.jwt.token"})
    assert response.status_code == 401


def test_expired_token_returns_401() -> None:
    app, settings = _create_secured_app()
    token = create_access_token(
        subject="user-1",
        scopes=["documents:read"],
        secret_key=settings.security.jwt_secret_key,
        expires_delta=timedelta(seconds=-10),
    )
    client = TestClient(app)

    response = client.get("/protected", headers={"Authorization": f"Bearer {token}"})
    assert response.status_code == 401
    assert response.json()["detail"] == "Token expired"


def test_insufficient_scope_returns_403() -> None:
    app, settings = _create_secured_app()
    token = create_access_token(
        subject="user-1",
        scopes=["documents:write"],
        secret_key=settings.security.jwt_secret_key,
    )
    client = TestClient(app)

    response = client.get("/protected", headers={"Authorization": f"Bearer {token}"})
    assert response.status_code == 403


def test_valid_token_and_scope_returns_200() -> None:
    app, settings = _create_secured_app()
    token = create_access_token(
        subject="service-a",
        scopes=["documents:read"],
        secret_key=settings.security.jwt_secret_key,
    )
    client = TestClient(app)

    response = client.get("/protected", headers={"Authorization": f"Bearer {token}"})
    assert response.status_code == 200
    assert response.json() == {"sub": "service-a", "scopes": ["documents:read"]}


def test_rate_limit_exceeded_returns_429() -> None:
    app, settings = _create_secured_app(rate_limit_requests=2)
    token = create_access_token(
        subject="service-b",
        scopes=["documents:read"],
        secret_key=settings.security.jwt_secret_key,
    )
    client = TestClient(app)
    headers = {"Authorization": f"Bearer {token}"}

    assert client.get("/protected", headers=headers).status_code == 200
    assert client.get("/protected", headers=headers).status_code == 200

    blocked = client.get("/protected", headers=headers)
    assert blocked.status_code == 429
    assert "Retry-After" in blocked.headers


@pytest.mark.asyncio
async def test_rate_limiter_bounds_memory_under_high_cardinality() -> None:
    limiter = InMemoryRateLimiter(max_requests=5, window_seconds=60, max_keys=3)

    for idx in range(10):
        allowed, _ = await limiter.check(f"user-{idx}:10.0.0.{idx}")
        assert allowed is True

    assert len(limiter._requests) <= 3
