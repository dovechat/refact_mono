import asyncio
import json
import logging
import os
from uuid import UUID

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from app.consumers.incoming_consumer import DLT_TOPIC, MAX_RETRIES, _run_after_commit
from app.core.kafka_producer import BOT_INCOMING_TOPIC
from app.core.log_filter import install_log_masking
from app.services.bot_service import BotService
from core.config import settings
from app.core import di

log = logging.getLogger(__name__)


async def process_with_retries(event_data: dict) -> tuple[bool, Exception | None]:
    """Попытки обработки апдейта бота (каждая в новой сессии БД)."""
    last_error: Exception | None = None
    for attempt in range(1, MAX_RETRIES + 1):
        after_commit: list = []
        try:
            async with di.transaction() as rc:
                await (await rc.get(BotService)).process_update(
                    UUID(event_data["line_id"]), event_data["update"], after_commit
                )
            await _run_after_commit(after_commit)
            return True, None
        except Exception as e:
            last_error = e
            log.error(
                "\n\n !!! --- ERROR --- !!! "
                "chat/app/consumers/bot_incoming_consumer.py "
                f"process_with_retries attempt={attempt} e={e}\n\n"
            )
            await asyncio.sleep(1)
    return False, last_error


async def handle_message(consumer, dlt_producer, message) -> None:
    """Обработать апдейт: ретраи -> DLT -> коммит оффсета."""
    event_data = message.value
    processed, error = await process_with_retries(event_data)
    if not processed:
        event_data["_error"] = str(error)
        await dlt_producer.send_and_wait(DLT_TOPIC, value=event_data)
    await consumer.commit()


async def start_consumer(group_id: str = "bot-incoming-consumer-group"):
    consumer = AIOKafkaConsumer(
        BOT_INCOMING_TOPIC,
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
            log.info("Bot incoming consumer started")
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
    asyncio.run(start_consumer(os.getenv("KAFKA_GROUP_ID", "bot-incoming-consumer-group")))

