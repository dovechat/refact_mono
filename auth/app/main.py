"""Auth service entry point."""

import logging
from contextlib import asynccontextmanager

from fastapi.middleware.cors import CORSMiddleware
from dishka.integrations.fastapi import setup_dishka

from api.app_start import start
from app.api.auth import private_router, public_router
from app.core.di import container
from core.config import settings

log = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app):
    yield
    await container.close()


app = start(
    title="DChat Auth Service",
    description="Authentication and registration",
    lifespan=lifespan,
)
setup_dishka(container, app)

app.include_router(public_router)
app.include_router(private_router)

CORS_ORIGINS = settings.cors_origins_list

app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS,
    allow_credentials="*" not in CORS_ORIGINS,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
async def health_check():
    return {"status": "ok"}
