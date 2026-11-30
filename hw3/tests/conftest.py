import asyncpg
import pytest
from fastapi.testclient import TestClient

import item_repository
import repository
import user_repository
from database import get_database_url
from main import app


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


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
async def db_connection():
    connection = await asyncpg.connect(get_database_url(), timeout=5)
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
