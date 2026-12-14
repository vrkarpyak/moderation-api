import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from redis.exceptions import RedisError

from database import create_database_pool
from prediction_cache import open_cache
from routers import moderation, predict


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with create_database_pool() as pool, open_cache() as cache:
        app.state.db_pool = pool
        app.state.cache = cache
        yield


app = FastAPI(title="moderation api", lifespan=lifespan)
app.include_router(predict.router)
app.include_router(moderation.router)
logger = logging.getLogger(__name__)


@app.get("/")
async def root():
    return {"message": "Hello World"}


@app.exception_handler(RequestValidationError)
async def validation_error_handler(request: Request, exc: RequestValidationError):
    return JSONResponse(
        status_code=400,
        content={"detail": jsonable_encoder(exc.errors())},
    )


@app.exception_handler(RedisError)
async def cache_error_handler(request: Request, exc: RedisError):
    logger.exception("cache invalidation failed")
    return JSONResponse(status_code=503, content={"detail": "please retry later"})


@app.exception_handler(Exception)
async def server_error_handler(request: Request, exc: Exception):
    logger.exception("prediction failed")
    return JSONResponse(
        status_code=500,
        content={"detail": "internal server error"},
    )
