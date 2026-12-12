import json
import uuid
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from app.repositories.chat_repo import ChatRepository
from app.repositories.permission_repo import PermissionRepository
from app.services.websocket_manager import ConnectionManager
from repo.user import UserRepository

CONV_ID = str(uuid.uuid4())
LINE_ID = uuid.uuid4()


def make_app(conv=None, membership=None, line_ids=None):
    chat_repo = AsyncMock()
    chat_repo.get_conversation_with_line = AsyncMock(return_value=conv)
    user_repo = AsyncMock()
    user_repo.get_membership = AsyncMock(return_value=membership)
    permission_repo = AsyncMock()
    permission_repo.get_user_line_ids = AsyncMock(
        return_value=[LINE_ID] if line_ids is None else line_ids
    )
    repos = {
        ChatRepository: chat_repo,
        UserRepository: user_repo,
        PermissionRepository: permission_repo,
    }
    rc = SimpleNamespace(get=AsyncMock(side_effect=lambda cls: repos[cls]))

    @asynccontextmanager
    async def _container():
        yield rc

    return SimpleNamespace(state=SimpleNamespace(dishka_container=_container))


def make_conv(channel_type="telegram_user", tenant_id=None):
    return SimpleNamespace(
        id=uuid.uuid4(),
        channel_type=channel_type,
        client_phone="79990002222",
        line_id=LINE_ID,
        line=SimpleNamespace(tenant_id=tenant_id or uuid.uuid4()),
    )


# ---------- connect ----------


@pytest.mark.asyncio
async def test_connect_conversation_not_found_closes_socket():
    manager = ConnectionManager()
    websocket = MagicMock()
    websocket.close = AsyncMock()

    await manager.connect(
        websocket,
        CONV_ID,
        make_app(conv=None),
        str(uuid.uuid4()),
        "tenant-1",
        "agent",
    )

    websocket.close.assert_awaited_once_with(code=1008, reason="Conversation not found")
    assert CONV_ID not in manager.active_connections


@pytest.mark.asyncio
async def test_connect_no_membership_closes_socket():
    # без membership соединение закрывается, а не падает с AttributeError
    manager = ConnectionManager()
    websocket = MagicMock()
    websocket.close = AsyncMock()

    await manager.connect(
        websocket,
        CONV_ID,
        make_app(conv=make_conv(), membership=None),
        str(uuid.uuid4()),
        "tenant-1",
        "agent",
    )

    websocket.close.assert_awaited_once_with(code=1008, reason="Access denied")
    assert CONV_ID not in manager.active_connections


@pytest.mark.asyncio
async def test_connect_no_line_access_closes_socket():
    manager = ConnectionManager()
    websocket = MagicMock()
    websocket.close = AsyncMock()
    app = make_app(
        conv=make_conv(),
        membership=SimpleNamespace(is_active=True),
        line_ids=[],
    )

    await manager.connect(
        websocket,
        CONV_ID,
        app,
        str(uuid.uuid4()),
        "tenant-1",
        "agent",
    )

    websocket.close.assert_awaited_once_with(code=1008, reason="Access denied")
    assert CONV_ID not in manager.active_connections


@pytest.mark.asyncio
async def test_connect_success_registers_socket():
    manager = ConnectionManager()
    websocket = MagicMock()
    websocket.client_state = SimpleNamespace(name="CONNECTED")
    app = make_app(
        conv=make_conv(channel_type="telegram_user"),
        membership=SimpleNamespace(is_active=True),
    )

    await manager.connect(
        websocket,
        CONV_ID,
        app,
        str(uuid.uuid4()),
        "tenant-1",
        "agent",
    )

    assert manager.active_connections[CONV_ID] == [websocket]


@pytest.mark.asyncio
async def test_connect_success_non_telegram_user():
    manager = ConnectionManager()
    websocket = MagicMock()
    websocket.client_state = SimpleNamespace(name="CONNECTED")
    app = make_app(
        conv=make_conv(channel_type="whatsapp_green"),
        membership=SimpleNamespace(is_active=True),
    )

    await manager.connect(
        websocket,
        CONV_ID,
        app,
        str(uuid.uuid4()),
        "tenant-1",
        "agent",
    )

    assert manager.active_connections[CONV_ID] == [websocket]


@pytest.mark.asyncio
async def test_connect_second_connection_appends():
    manager = ConnectionManager()
    existing_ws = MagicMock()
    manager.active_connections[CONV_ID] = [existing_ws]

    websocket = MagicMock()
    websocket.client_state = SimpleNamespace(name="CONNECTED")
    app = make_app(
        conv=make_conv(channel_type="telegram_user"),
        membership=SimpleNamespace(is_active=True),
    )

    await manager.connect(
        websocket,
        CONV_ID,
        app,
        str(uuid.uuid4()),
        "tenant-1",
        "agent",
    )

    assert manager.active_connections[CONV_ID] == [existing_ws, websocket]


# ---------- disconnect ----------


@pytest.mark.asyncio
async def test_disconnect_removes_socket_and_key_when_empty():
    manager = ConnectionManager()
    websocket = MagicMock()
    manager.active_connections["conv-1"] = [websocket]

    await manager.disconnect("conv-1", websocket)

    assert "conv-1" not in manager.active_connections


@pytest.mark.asyncio
async def test_disconnect_keeps_key_when_others_remain():
    manager = ConnectionManager()
    ws1, ws2 = MagicMock(), MagicMock()
    manager.active_connections["conv-1"] = [ws1, ws2]

    await manager.disconnect("conv-1", ws1)

    assert manager.active_connections["conv-1"] == [ws2]


@pytest.mark.asyncio
async def test_disconnect_unknown_conversation_no_crash():
    manager = ConnectionManager()
    await manager.disconnect("missing-conv", MagicMock())


# ---------- pubsub senders ----------


@pytest.mark.asyncio
async def test_send_new_message_publishes_to_redis():
    manager = ConnectionManager()
    with patch("app.services.websocket_manager.rdb") as mock_rdb:
        mock_rdb.publish = AsyncMock()
        await manager.send_new_message("conv-1", {"text": "hi"})
    mock_rdb.publish.assert_awaited_once_with("ws:new_message:conv-1", json.dumps({"text": "hi"}))


@pytest.mark.asyncio
async def test_send_message_status_publishes_to_redis():
    manager = ConnectionManager()
    with patch("app.services.websocket_manager.rdb") as mock_rdb:
        mock_rdb.publish = AsyncMock()
        await manager.send_message_status("conv-1", {"status": "sent"})
    mock_rdb.publish.assert_awaited_once_with(
        "ws:message_status:conv-1", json.dumps({"status": "sent"})
    )


@pytest.mark.asyncio
async def test_send_message_update_publishes_to_redis():
    manager = ConnectionManager()
    with patch("app.services.websocket_manager.rdb") as mock_rdb:
        mock_rdb.publish = AsyncMock()
        await manager.send_message_update("conv-1", {"text": "edited"})
    mock_rdb.publish.assert_awaited_once_with(
        "ws:message_update:conv-1", json.dumps({"text": "edited"})
    )


# ---------- tenant connections ----------


@pytest.mark.asyncio
async def test_connect_tenant_and_disconnect_tenant():
    manager = ConnectionManager()
    websocket = MagicMock()

    await manager.connect_tenant(websocket, "tenant-1")
    assert manager.tenant_connections["tenant-1"] == [websocket]

    await manager.disconnect_tenant("tenant-1", websocket)
    assert "tenant-1" not in manager.tenant_connections


@pytest.mark.asyncio
async def test_send_new_conversation_publishes_to_redis():
    manager = ConnectionManager()
    with patch("app.services.websocket_manager.rdb") as mock_rdb:
        mock_rdb.publish = AsyncMock()
        await manager.send_new_conversation("tenant-1", {"id": "conv-1"})

    mock_rdb.publish.assert_awaited_once_with(
        "ws:new_conversation:tenant-1", json.dumps({"id": "conv-1"})
    )


@pytest.mark.asyncio
async def test_send_new_conversation_unknown_tenant_no_crash():
    manager = ConnectionManager()
    with patch("app.services.websocket_manager.rdb") as mock_rdb:
        mock_rdb.publish = AsyncMock()
        await manager.send_new_conversation("missing-tenant", {"id": "conv-1"})

    mock_rdb.publish.assert_awaited_once()