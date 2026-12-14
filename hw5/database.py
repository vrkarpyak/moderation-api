import os

import asyncpg


transient_db_errors = (
    OSError,
    TimeoutError,
    asyncpg.PostgresConnectionError,
    asyncpg.CannotConnectNowError,
    asyncpg.TooManyConnectionsError,
    asyncpg.SerializationError,
    asyncpg.DeadlockDetectedError,
    asyncpg.QueryCanceledError,
)


def get_database_url() -> str:
    return os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5435/hw")


def create_database_pool() -> asyncpg.Pool:
    return asyncpg.create_pool(
        get_database_url(), min_size=0, timeout=5, command_timeout=15
    )
