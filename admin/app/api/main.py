"""Admin service entry point."""

import logging
from contextlib import asynccontextmanager

from dishka.integrations.fastapi import setup_dishka
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app.api.v1 import billing, dashboard, instances, lines, tenants, users
from core.config import settings
from app.core.di import container

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("uvicorn.error")

from api.app_start import start


@asynccontextmanager
async def lifespan(app):
    yield
    await container.close()


app = start(
    title="DChat Admin Service",
    description="Admin WebSocket and REST API for real-time messaging",
    server_prefix="/admin",
    lifespan=lifespan,
)
setup_dishka(container, app)


CORS_ORIGINS = settings.cors_origins_list

app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS,
    allow_credentials="*" not in CORS_ORIGINS,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.exception_handler(RequestValidationError)
async def h(request, exc):
    logging.error(exc.errors())
    return JSONResponse(status_code=422, content={"detail": exc.errors()})


API_PREFIX = "/api/v1"

app.include_router(dashboard.router, prefix=API_PREFIX)
app.include_router(users.router, prefix=API_PREFIX)
app.include_router(lines.router, prefix=API_PREFIX)
app.include_router(instances.router, prefix=API_PREFIX)
app.include_router(billing.router, prefix=API_PREFIX)
app.include_router(billing.tariff_router, prefix=API_PREFIX)
app.include_router(tenants.router, prefix=API_PREFIX)


@app.get("/health", tags=["Health"])
async def health():
    return {"status": "ok", "service": "admin"}
