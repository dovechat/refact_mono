import uuid
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from app.api.auth import public_router
from app.core.dependencies import get_auth_service
from core.dependencies import get_db


def make_client(auth_service) -> TestClient:
    app = FastAPI()
    app.include_router(public_router)
    app.dependency_overrides[get_auth_service] = lambda: auth_service
    app.dependency_overrides[get_db] = lambda: MagicMock()
    return TestClient(app)


def test_accept_invite_success():
    pair = {
        "access_token": "a",
        "refresh_token": "r",
        "token_type": "bearer",
    }
    service = MagicMock()
    service.accept_invite = AsyncMock(return_value=pair)
    client = make_client(service)
    resp = client.post(
        "/auth/invite/accept",
        json={"token": "tok-" + uuid.uuid4().hex, "password": "StrongPass123"},
    )
    assert resp.status_code == 200
    assert resp.json()["access_token"] == "a"
    service.accept_invite.assert_awaited_once()


def test_accept_invite_service_error():
    service = MagicMock()
    service.accept_invite = AsyncMock(
        side_effect=HTTPException(status_code=400, detail="Invalid invite")
    )
    client = make_client(service)
    resp = client.post(
        "/auth/invite/accept",
        json={"token": "bad", "password": "StrongPass123"},
    )
    assert resp.status_code == 400
    assert resp.json()["detail"] == "Invalid invite"