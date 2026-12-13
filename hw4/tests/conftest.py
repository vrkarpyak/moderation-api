from contextlib import closing
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit
from uuid import uuid4

import asyncpg
import psycopg2
import pytest
from fastapi.testclient import TestClient
from psycopg2.sql import SQL, Identifier

import audit
import item_repository
import repository
import user_repository
from database import get_database_url
from main import app
from schemas import moderation_event


@pytest.fixture
def item_data():
    return {
        "seller_id": 1,
        "is_verified_seller": False,
        "item_id": 10,
        "name": "велосипед",
        "description": "продаю велосипед",
        "category": 2,
        "images_qty": 1,
    }


@pytest.fixture
def client():
    with TestClient(app, raise_server_exceptions=False) as client:
        yield client


@pytest.fixture(autouse=True)
def clear_repository():
    repository.predictions.clear()
    yield
    repository.predictions.clear()


@pytest.fixture(autouse=True)
def prediction_log(tmp_path, monkeypatch):
    log_path = tmp_path / "predictions.jsonl"
    monkeypatch.setattr(audit, "predictions_log", log_path)
    return log_path


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture(scope="session")
def test_database_url():
    url = get_database_url()
    schema = f"test_hw4_{uuid4().hex}"
    migrations = Path(__file__).resolve().parents[1] / "db" / "migrations"
    with closing(psycopg2.connect(url, connect_timeout=5)) as connection:
        with connection, connection.cursor() as cursor:
            cursor.execute(SQL("create schema {}").format(Identifier(schema)))
            cursor.execute(SQL("set local search_path to {}").format(Identifier(schema)))
            for migration in sorted(migrations.glob("V*.sql")):
                cursor.execute(migration.read_text(encoding="utf-8"))
        parts = urlsplit(url)
        params = dict(parse_qsl(parts.query))
        params["search_path"] = schema
        try:
            yield parts._replace(query=urlencode(params)).geturl()
        finally:
            with connection, connection.cursor() as cursor:
                cursor.execute(SQL("drop schema {} cascade").format(Identifier(schema)))


@pytest.fixture
def db_client(test_database_url, monkeypatch):
    monkeypatch.setenv("DATABASE_URL", test_database_url)
    with TestClient(app, raise_server_exceptions=False) as client:
        yield client


@pytest.fixture
async def db_pool(test_database_url):
    async with asyncpg.create_pool(test_database_url, min_size=0, timeout=5) as pool:
        yield pool


@pytest.fixture
async def db_connection(test_database_url):
    connection = await asyncpg.connect(test_database_url, timeout=5)
    try:
        yield connection
    finally:
        await connection.close()


@pytest.fixture
async def db_user(db_connection, request):
    user = {
        "first_name": "Иван",
        "last_name": "Петров",
        "is_verified": getattr(request, "param", False),
        "violations_qty": 2,
    }
    user_id = await user_repository.create_user(db_connection, **user)
    try:
        yield {"id": user_id, **user}
    finally:
        await db_connection.execute("delete from users where id = $1", user_id)


@pytest.fixture
async def db_item(db_connection, db_user, request):
    item = {
        "seller_id": db_user["id"],
        "name": "велосипед",
        "description": "продаю велосипед",
        "category": 2,
        "images_qty": getattr(request, "param", 0),
    }
    item_id = await item_repository.create_item(db_connection, **item)
    try:
        yield {"id": item_id, **item}
    finally:
        await db_connection.execute("delete from items where id = $1", item_id)


@pytest.fixture
async def queue_task(db_client, db_connection, db_item):
    events = []

    async def create():
        response = db_client.post("/async_predict", json={"item_id": db_item["id"]})
        assert response.status_code == 202
        task_id = response.json()["task_id"]
        payload = await db_connection.fetchval(
            "select payload from outbox where payload ->> 'task_id' = $1", str(task_id)
        )
        event = moderation_event.model_validate_json(payload)
        events.append(event)
        return event

    yield create

    for event in events:
        await db_connection.execute("delete from processed_events where event_id = $1", event.event_id)
        await db_connection.execute("delete from outbox where event_id = $1", event.event_id)
        await db_connection.execute("delete from moderation_results where id = $1", event.task_id)


@pytest.fixture
async def queued_event(queue_task):
    return await queue_task()
