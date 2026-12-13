import asyncio
import logging

import asyncpg
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

import outbox_repository
from database import create_database_pool, transient_db_errors
from jobs.kafka import open_producer


logger = logging.getLogger(__name__)
poll_interval = 1.0
reconnect_interval = 3.0
relay_errors = (KafkaError, asyncpg.PostgresError, *transient_db_errors)


async def publish_batch(pool: asyncpg.Pool, producer: AIOKafkaProducer, limit: int = 20) -> int:
    async with pool.acquire(timeout=5) as connection:
        async with connection.transaction():
            rows = await outbox_repository.lock_unpublished(connection, limit)
            for row in rows:
                await producer.send_and_wait(
                    row["topic"], key=row["key"].encode(), value=row["payload"].encode()
                )
            if rows:
                await outbox_repository.mark_published(
                    connection, [row["event_id"] for row in rows]
                )
    return len(rows)


async def main() -> None:
    async with create_database_pool() as pool:
        while True:
            try:
                async with open_producer() as producer:
                    logger.info("outbox relay started")
                    while True:
                        if await publish_batch(pool, producer) == 0:
                            await asyncio.sleep(poll_interval)
            except relay_errors as error:
                logger.warning("outbox relay will retry in %s s: %s", reconnect_interval, error)
                await asyncio.sleep(reconnect_interval)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(message)s")
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
