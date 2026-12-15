"""Kafka: повторная доставка и порядок commit -> отправка событий."""

import uuid
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from app.api.v1.chat import _enqueue_outgoing
from app.consumers import incoming_consumer


@pytest.mark.asyncio
async def test_incoming_redelivery_creates_one_message():
    stored = []
    chat_service = MagicMock()
    chat_service.get_or_create_conversation = AsyncMock(
        return_value=SimpleNamespace(id=uuid.uuid4())
    )

    async def get_multi(filters):
        return [m for m in stored if m == filters["channel_msg_id"][0]]

    async def save_incoming_message(**kwargs):
        stored.append(str(kwargs["event"].message.id))
        return MagicMock(id=len(stored), model_dump=MagicMock(return_value={}))

    chat_service.msg_repo.get_multi = AsyncMock(side_effect=get_multi)
    chat_service.save_incoming_message = AsyncMock(side_effect=save_incoming_message)
    event_data = {
        "event_type": "message_created",
        "line_id": str(uuid.uuid4()),
        "peer_phone": "+79990001122",
        "message": {"id": 1, "text": "hi", "date": 1700000000},
    }

    with patch.object(incoming_consumer.manager, "send_new_message", new=AsyncMock()):
        for _ in range(2):
            await incoming_consumer.process_message(event_data, chat_service)

    assert chat_service.save_incoming_message.await_count == 1


@pytest.mark.asyncio
async def test_incoming_crm_event_sent_after_commit():
    order = []

    @asynccontextmanager
    async def transaction():
        rc = MagicMock()
        rc.get = AsyncMock(return_value=chat_service)
        yield rc
        order.append("commit")

    chat_service = MagicMock()
    chat_service.msg_repo.get_multi = AsyncMock(return_value=[])
    chat_service.get_or_create_conversation = AsyncMock(
        return_value=SimpleNamespace(id=uuid.uuid4())
    )
    chat_service.save_incoming_message = AsyncMock(
        return_value=MagicMock(id=1, model_dump=MagicMock(return_value={}))
    )
    crm_client = MagicMock()
    crm_client.send_to_crm = AsyncMock(side_effect=lambda **_: order.append("crm"))
    event_data = {
        "event_type": "message_created",
        "line_id": str(uuid.uuid4()),
        "peer_phone": "+79990001122",
        "message": {"id": 1, "text": "hi", "date": 1700000000},
    }

    with (
        patch.object(incoming_consumer.di, "transaction", transaction),
        patch.object(incoming_consumer, "get_crm_client", return_value=crm_client),
        patch.object(incoming_consumer.manager, "send_new_message", new=AsyncMock()),
    ):
        ok, _ = await incoming_consumer.process_with_retries(event_data)

    assert ok is True
    assert order == ["commit", "crm"]


@pytest.mark.asyncio
async def test_enqueue_outgoing_propagates_kafka_failure():
    conv = SimpleNamespace(id=uuid.uuid4(), channel_type="vk", client_phone="+79990001122")
    chat_service = MagicMock()
    chat_service.conv_repo.get_by_id = AsyncMock(return_value=conv)
    chat_service.conv_msg = AsyncMock(return_value=(conv, SimpleNamespace(id=42)))
    data = MagicMock(conversation_id=conv.id, phone="+79990001122", crm_message_id="crm-1")
    data.model_copy.return_value = data
    user = SimpleNamespace(id=uuid.uuid4(), email="user@test.com")

    with patch("app.api.v1.chat.kafka_producer") as producer:
        producer.send_message = AsyncMock(side_effect=RuntimeError("kafka down"))
        with pytest.raises(RuntimeError):
            await _enqueue_outgoing("vk", data, [], user, chat_service, check_access=False)