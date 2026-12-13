import os
from pathlib import Path


moderation_topic = "moderation.requests"
moderation_dlq_topic = "moderation.requests.dlq"
logs_dir = Path(__file__).resolve().parent / "logs"


def kafka_brokers() -> str:
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
