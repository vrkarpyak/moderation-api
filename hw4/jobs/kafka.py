from contextlib import asynccontextmanager

from aiokafka import AIOKafkaProducer

from settings import kafka_brokers


@asynccontextmanager
async def open_producer():
    producer = AIOKafkaProducer(
        bootstrap_servers=kafka_brokers(), acks="all", request_timeout_ms=5000
    )
    try:
        await producer.start()
        yield producer
    finally:
        await producer.stop()
