import json

from aiokafka import AIOKafkaProducer

from core.config import settings

_producer: AIOKafkaProducer | None = None


async def start_kafka():
    global _producer
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
    )
    await producer.start()
    _producer = producer


async def stop_kafka():
    global _producer
    if _producer is None:
        return
    await _producer.stop()
    _producer = None


async def send_event(topic: str, data: dict):
    if _producer is None:
        raise RuntimeError("Kafka producer is not started")
    await _producer.send_and_wait(
        topic,
        json.dumps(data, ensure_ascii=False).encode(),
    )