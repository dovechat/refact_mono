import logging
import uuid
from urllib.parse import urlencode

from fastapi import APIRouter, Depends, Query
from fastapi.responses import RedirectResponse

from dishka.integrations.fastapi import FromDishka, inject

from app.core.dependencies import (
    check_tenant_access,
)
from app.core.uow import account_transaction
from app.schemas.vk_oauth_schemas import VKOAuthConfirmRequest, VKOAuthStartResponse
from app.services.vk_oauth_service import VKOAuthService
from core.config import settings

log = logging.getLogger(__name__)

vk_oauth_router = APIRouter(
    prefix="/tenants/{tenant_id}/lines/{line_id}/account/vk/oauth",
    tags=["vk_oauth"],
    dependencies=[Depends(account_transaction)],
)


@vk_oauth_router.get("/start", response_model=VKOAuthStartResponse)
@inject
async def vk_oauth_start(
    service: FromDishka[VKOAuthService],
    line_id: uuid.UUID,
    tenant_id: uuid.UUID = Depends(check_tenant_access),
) -> VKOAuthStartResponse:
    await service.ensure_line(tenant_id, line_id)
    url = service.build_authorize_url(tenant_id, line_id)
    return VKOAuthStartResponse(authorize_url=url)


@vk_oauth_router.get("/callback")
@inject
async def vk_oauth_callback(
    service: FromDishka[VKOAuthService],
    code: str | None = Query(default=None),
    state: str | None = Query(default=None),
    error: str | None = Query(default=None),
):
    result_url = settings.VK_OAUTH_RESULT_URL
    if error or not code or not state:
        return RedirectResponse(f"{result_url}?{urlencode({'error': 'no_code'})}")

    try:
        payload, groups = await service.handle_callback(code, state)
    except Exception as e:
        log.warning("vk oauth callback failed: %s", type(e).__name__)
        return RedirectResponse(f"{result_url}?{urlencode({'error': type(e).__name__})}")

    query = [("payload", payload)] + [("g", f"{g.id}:{g.name}") for g in groups]
    return RedirectResponse(f"{result_url}?{urlencode(query)}")


@vk_oauth_router.post("/confirm")
@inject
async def vk_oauth_confirm(
    service: FromDishka[VKOAuthService],
    body: VKOAuthConfirmRequest,
    line_id: uuid.UUID,
    tenant_id: uuid.UUID = Depends(check_tenant_access),
):
    return await service.confirm_group(body.payload, body.group_id, tenant_id, line_id)
