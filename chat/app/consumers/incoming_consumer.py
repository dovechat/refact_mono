import asyncio
import json
import logging
import os
from uuid import UUID

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from app.core.log_filter import install_log_masking
from app.schemas.telegram_schemas import IncomingEvent, IncomingMessage
from app.services.chat_service import ChatService
from app.services.crm_client import CrmClient, get_crm_client
from app.services.websocket_manager import manager
from core.config import settings
from app.core import di

log = logging.getLogger(__name__)

DLT_TOPIC = "incoming_dlt"
MAX_RETRIES = 5


async def process_message(
    event_data: dict,
    chat_service: ChatService,
    crm_client: CrmClient | None = None,
    after_commit: list | None = None,
):

    line_id_ = event_data.get("line_id", "")

    line_id_1 = UUID(line_id_)

    conversation = await chat_service.get_or_create_conversation(
        line_id=line_id_1,
        peer_phone=event_data.get("peer_phone", ""),
        channel_type="telegram_user",
    )
    conversation_id = conversation.id

    event_type = event_data.get("event_type")

    if event_type == "message_created":
        event = IncomingEvent(
            message=IncomingMessage(
                **event_data["message"],
            ),
            line_id=line_id_1,
        )

    elif event_type == "message_edit":
        messages = await chat_service.msg_repo.get_multi(
            filters={
                "conversation_id": conversation_id,
                "channel_msg_id": [str(event_data["message"]["id"])],
            }
        )
        db_id = str(messages[0].id) if messages else None
        await chat_service.edit_message(
            conversation_id=conversation_id,
            channel_msg_id=str(event_data["message"]["id"]),
            text=event_data["message"].get("text"),
        )

        async def notify_edit() -> None:
            await crm_client.edit_to_crm(
                line_id=line_id_1,
                conversation_id=conversation_id,
                message_id=db_id,
                text=event_data["message"].get("text") or "",
                channel_type="telegram_user",
            )

        if crm_client and db_id:
            if after_commit is None:
                await _run_after_commit([notify_edit])
            else:
                after_commit.append(notify_edit)
        return

    elif event_type == "message_delete":
        channel_msg_ids = [str(i) for i in event_data["message_ids"]]
        messages = await chat_service.msg_repo.get_multi(
            filters={
                "conversation_id": conversation_id,
                "channel_msg_id": channel_msg_ids,
            }
        )
        db_ids = [str(m.id) for m in messages]
        await chat_service.delete_incoming_message(
            conversation_id=conversation_id,
            channel_msg_ids=channel_msg_ids,
        )

        async def notify_delete() -> None:
            for db_id in db_ids:
                await crm_client.delete_from_crm(
                    line_id=line_id_1,
                    conversation_id=conversation_id,
                    client_phone="",
                    message_id=db_id,
                    channel_type="telegram_user",
                )

        if crm_client and db_ids:
            if after_commit is None:
                await _run_after_commit([notify_delete])
            else:
                after_commit.append(notify_delete)
        return

    duplicates = await chat_service.msg_repo.get_multi(
        filters={
            "conversation_id": conversation_id,
            "channel_msg_id": [str(event_data["message"]["id"])],
        }
    )
    if duplicates:
        log.info(f"Incoming duplicate skipped conversation_id={conversation_id}")
        return

    media = event_data["message"].get("media", [])

    message_data = await chat_service.save_incoming_message(
        conversation_id=conversation_id,
        peer_phone=event_data["peer_phone"],
        event=event,
        media_items=media,
    )

    async def notify() -> None:
        if event_type == "message_created" and crm_client:
            sender = event_data["message"].get("sender") or {}
            await crm_client.send_to_crm(
                line_id=line_id_1,
                conversation_id=conversation_id,
                client_phone=event_data["peer_phone"],
                client_name=sender.get("username") or "",
                text=event_data["message"].get("text") or "",
                message_id=str(message_data.id),
                channel_type="telegram_user",
                media=media,
            )
        await manager.send_new_message(
            conversation_id,
            message_data.model_dump(mode="json"),
        )

    if after_commit is None:
        await notify()
    else:
        after_commit.append(notify)


async def _run_after_commit(actions: list) -> None:
    """События в CRM и websocket после commit; сбой не откатывает сообщение."""
    for action in actions:
        try:
            await action()
        except Exception as e:
            log.error(
                "\n\n !!! --- ERROR --- !!! "
                "mono/chat/app/consumers/incoming_consumer.py "
                f"_run_after_commit action failed e={e}\n\n"
            )


async def process_with_retries(
    event_data: dict,
    max_retries: int = MAX_RETRIES,
) -> tuple[bool, Exception | None]:
    """Попытки обработки входящего сообщения (каждая — в новой сессии БД)."""
    last_error: Exception | None = None
    for attempt in range(1, max_retries + 1):
        after_commit: list = []
        try:
            async with di.transaction() as rc:
                chat_service = await rc.get(ChatService)
                await process_message(
                    event_data,
                    chat_service,
                    get_crm_client(),
                    after_commit,
                )
            await _run_after_commit(after_commit)
            return True, None

        except Exception as e:
            last_error = e
            log.error(
                f"Incoming message failed (attempt {attempt}): {e}",
                exc_info=True,
            )
            await asyncio.sleep(1)
    return False, last_error


async def handle_message(consumer, dlt_producer, message) -> None:
    """Обработать входящее сообщение: ретраи -> DLT -> коммит оффсета."""
    event_data = message.value
    attempt = event_data.get("_attempt", 0) + 1
    event_data["_attempt"] = attempt

    processed, error = await process_with_retries(event_data)
    if processed:
        await consumer.commit()
    else:
        # оффсет не коммитим до успеха; после исчерпания лимита — в DLT
        event_data["_error"] = str(error)
        log.error(f"Incoming message moved to DLT: {error}")
        await dlt_producer.send_and_wait(DLT_TOPIC, value=event_data)
        await consumer.commit()


async def start_consumer(
    group_id: str = "incoming-consumer-group",
    topics: list[str] | None = None,
):
    consumer = AIOKafkaConsumer(
        *(
            topics
            or [
                "telegram_user_incoming",
                "telegram_user_message_edit",
                "telegram_user_message_delete",
            ]
        ),
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=group_id,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    dlt_producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    while True:
        try:
            await consumer.start()
            await dlt_producer.start()
            log.info("Incoming consumer started")
            break
        except Exception as e:
            log.error(f"Failed to connect to Kafka, retrying in 5s: {e}")
            await asyncio.sleep(5)

    try:
        async for message in consumer:
            await handle_message(consumer, dlt_producer, message)

    finally:
        await consumer.stop()
        await dlt_producer.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    install_log_masking()

    group_id = os.getenv(
        "KAFKA_GROUP_ID",
        "incoming-consumer-group",
    )

    asyncio.run(start_consumer(group_id=group_id))
