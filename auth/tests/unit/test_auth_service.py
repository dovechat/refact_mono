import uuid
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi import HTTPException

from app.services.auth_service import AuthService


@pytest.mark.asyncio
async def test_switch_context_success():
    jwt_service = MagicMock()
    jwt_service.create_token_pair.return_value = {"access_token": "ok", "refresh_token": "tok"}
    uow = MagicMock()

    auth_service = AuthService(uow, jwt_service)
    u_id = uuid.uuid4()
    t_id = uuid.uuid4()

    membership = MagicMock(role="admin")
    mock_user = MagicMock(role="user")
    uow.users.get_membership = AsyncMock(return_value=membership)
    uow.users.get_by_id = AsyncMock(return_value=mock_user)

    result = await auth_service.switch_context(u_id, t_id)

    assert result == {"access_token": "ok", "refresh_token": "tok"}
    uow.users.get_membership.assert_called_once_with(u_id, t_id)


@pytest.mark.asyncio
async def test_switch_context_forbidden():
    jwt_service = MagicMock()
    uow = MagicMock()
    auth_service = AuthService(uow, jwt_service)

    uow.users.get_membership = AsyncMock(return_value=None)

    with pytest.raises(HTTPException) as exc:
        await auth_service.switch_context(uuid.uuid4(), uuid.uuid4())
    assert exc.value.status_code == 403
