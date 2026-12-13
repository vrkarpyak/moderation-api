import asyncio
import base64
import json
import logging
import random
from datetime import datetime, timezone

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRecord, TopicPartition
from aiokafka.errors import KafkaError
from pydantic import ValidationError

import item_repository
import moderation_repository
import services
from database import create_database_pool, transient_db_errors
from jobs.kafka import open_producer
from schemas import moderation_event, moderation_event_ids
from settings import kafka_brokers, moderation_dlq_topic, moderation_topic


logger = logging.getLogger(__name__)
max_attempts = 3
backoff_base = 0.5
backoff_max_delay = 10.0
backoff_jitter = 0.25
reconnect_interval = 3.0
delivery_errors = (KafkaError, asyncpg.PostgresError, *transient_db_errors)


class TemporaryModerationError(Exception):
    pass


class PermanentModerationError(Exception):
    pass


def backoff_delay(attempt: int) -> float:
    exponential_delay = min(backoff_base * 2**attempt, backoff_max_delay)
    return exponential_delay + random.uniform(0, backoff_jitter)


async def handle_event(pool: asyncpg.Pool, event: moderation_event) -> None:
    try:
        async with pool.acquire(timeout=5) as connection:
            async with connection.transaction():
                if not await moderation_repository.claim_event(connection, event.event_id):
                    logger.info("skipped duplicate event %s", event.event_id)
                    return

                task = await moderation_repository.lock_task(connection, event.task_id)
                if task is None or task["item_id"] != event.item_id:
                    raise PermanentModerationError("task does not match the event")
                if task["status"] != "pending":
                    return

                item = await item_repository.get_item_for_prediction(connection, event.item_id)
                if item is None:
                    raise PermanentModerationError("item not found")
                try:
                    result = await asyncio.wait_for(
                        asyncio.to_thread(services.predict, item), timeout=10
                    )
                except (TemporaryModerationError, PermanentModerationError):
                    raise
                except TimeoutError as error:
                    raise TemporaryModerationError("prediction timed out") from error
                except Exception as error:
                    raise PermanentModerationError(str(error) or type(error).__name__) from error
                await moderation_repository.complete_task(connection, event.task_id, result)
    except transient_db_errors as error:
        raise TemporaryModerationError(str(error) or type(error).__name__) from error


async def handle_with_retry(
    pool: asyncpg.Pool, event: moderation_event
) -> tuple[TemporaryModerationError | PermanentModerationError | None, int]:
    attempt = 1
    while True:
        try:
            await handle_event(pool, event)
            return None, attempt
        except PermanentModerationError as error:
            return error, attempt
        except TemporaryModerationError as error:
            if attempt == max_attempts:
                return error, attempt
            delay = backoff_delay(attempt - 1)
            logger.warning(
                "task %s failed on attempt %s, retry in %.2fs: %s",
                event.task_id, attempt, delay, error,
            )
            await asyncio.sleep(delay)
            attempt += 1


async def send_to_dlq(
    producer: AIOKafkaProducer, message: ConsumerRecord, error: Exception, attempts: int
) -> None:
    original = None
    if message.value is not None:
        try:
            original = message.value.decode("utf-8")
        except UnicodeDecodeError:
            original = {"base64": base64.b64encode(message.value).decode("ascii")}

    payload = {
        "original": original,
        "error_type": type(error).__name__,
        "error": str(error),
        "attempts": attempts,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "source": {
            "topic": message.topic,
            "partition": message.partition,
            "offset": message.offset,
        },
    }
    await producer.send_and_wait(
        moderation_dlq_topic, key=message.key, value=json.dumps(payload).encode()
    )


async def finalize_failure(
    pool: asyncpg.Pool,
    producer: AIOKafkaProducer,
    message: ConsumerRecord,
    event: moderation_event_ids | None,
    error: Exception,
    attempts: int,
) -> None:
    while True:
        try:
            if event is None:
                await send_to_dlq(producer, message, error, attempts)
            else:
                async with pool.acquire(timeout=5) as connection:
                    async with connection.transaction():
                        if not await moderation_repository.claim_event(connection, event.event_id):
                            logger.info("skipped duplicate event %s", event.event_id)
                            return
                        await moderation_repository.fail_task(connection, event, str(error))
                        await send_to_dlq(producer, message, error, attempts)
            logger.warning(
                "sent %s:%s:%s to dlq: %s",
                message.topic, message.partition, message.offset, error,
            )
            return
        except delivery_errors as delivery_error:
            logger.warning("could not finish failure handling, will retry: %s", delivery_error)
            await asyncio.sleep(reconnect_interval)


async def process_message(
    pool: asyncpg.Pool,
    producer: AIOKafkaProducer,
    consumer: AIOKafkaConsumer,
    message: ConsumerRecord,
) -> None:
    try:
        event = moderation_event.model_validate_json(message.value)
    except ValidationError as error:
        try:
            event_ids = moderation_event_ids.model_validate_json(message.value)
        except ValidationError:
            event_ids = None
        await finalize_failure(
            pool,
            producer,
            message,
            event_ids,
            PermanentModerationError(f"invalid message: {error}"),
            1,
        )
    else:
        error, attempts = await handle_with_retry(pool, event)
        if error is not None:
            await finalize_failure(pool, producer, message, event, error, attempts)

    partition = TopicPartition(message.topic, message.partition)
    await consumer.commit({partition: message.offset + 1})


async def main() -> None:
    async with create_database_pool() as pool:
        while True:
            consumer = AIOKafkaConsumer(
                moderation_topic,
                bootstrap_servers=kafka_brokers(),
                group_id="moderation-worker",
                enable_auto_commit=False,
                auto_offset_reset="earliest",
                request_timeout_ms=5000,
            )
            try:
                async with open_producer() as producer:
                    await consumer.start()
                    logger.info("moderation worker started")
                    async for message in consumer:
                        await process_message(pool, producer, consumer, message)
            except delivery_errors as error:
                logger.warning("moderation worker will reconnect: %s", error)
            finally:
                await consumer.stop()
            await asyncio.sleep(reconnect_interval)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(message)s")
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
