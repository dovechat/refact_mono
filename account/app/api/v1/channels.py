import logging
import uuid

from fastapi import APIRouter, Depends
from fastapi.security import HTTPBearer

from app.core.dependencies import (
    check_tenant_access,
    get_channel_service,
    get_cleanup_service,
)
from app.schemas.channel_schemas import (
    ChannelAccountResponse,
    CreateWabaSchema,
    CreateWhatsAppGreenSchema,
    TelegramBotCredentials,
    TelegramUserCredentials,
    VKCredentials,
)
from app.services.channel_service import ChannelAccountService
from core.dependencies import get_current_user
from models.lines import ChannelType
from schemas.auth_schemas import UserContext
from services.cleanup_service import CleanupService

log = logging.getLogger("uvicorn.error")
auth_scheme = HTTPBearer()

channel_router = APIRouter(
    tags=["Channels"],
    prefix="/tenants/{tenant_id}/lines/{line_id}/account",
    dependencies=[Depends(auth_scheme)],
)


@channel_router.get("/", response_model=list[ChannelAccountResponse])
async def get_channel_accounts(
    line_id: uuid.UUID,
    current_user: UserContext = Depends(get_current_user),
    tenant_id: uuid.UUID = Depends(check_tenant_access),
    channel_service: ChannelAccountService = Depends(get_channel_service),
) -> list[ChannelAccountResponse]:
    return await channel_service.get_accounts(line_id, tenant_id)


@channel_router.patch("/toggle/{channel_type}")
async def update_account(
    line_id: uuid.UUID,
    channel_type: ChannelType,
    tenant_id: uuid.UUID = Depends(check_tenant_access),
    channel_service: ChannelAccountService = Depends(get_channel_service),
):
    return await channel_service.update_account(line_id, tenant_id, channel_type)


@channel_router.patch("/telegram-bot", response_model=ChannelAccountResponse)
async def update_telegram_bot_credentials(
    line_id: uuid.UUID,
    credentials: TelegramBotCredentials,
    current_user: UserContext = Depends(get_current_user),
    tenant_id: uuid.UUID = Depends(check_tenant_access),
    channel_service: ChannelAccountService = Depends(get_channel_service),
) -> ChannelAccountResponse:
    """Update Telegram Bot credentials"""
    return await channel_service.update_telegram_bot(line_id, tenant_id, credentials)


@channel_router.patch("/telegram-user", response_model=ChannelAccountResponse)
async def update_telegram_user_credentials(
    line_id: uuid.UUID,
    credentials: TelegramUserCredentials,
    current_user: UserContext = Depends(get_current_user),
    tenant_id: uuid.UUID = Depends(check_tenant_access),
    channel_service: ChannelAccountService = Depends(get_channel_service),
) -> ChannelAccountResponse:
    """Update Telegram User credentials"""
    return await channel_service.update_telegram_user(line_id, tenant_id, credentials)


@channel_router.patch("/vk", response_model=ChannelAccountResponse)
async def update_vk_credentials(
    line_id: uuid.UUID,
    credentials: VKCredentials,
    current_user: UserContext = Depends(get_current_user),
    tenant_id: uuid.UUID = Depends(check_tenant_access),
    channel_service: ChannelAccountService = Depends(get_channel_service),
) -> ChannelAccountResponse:
    """Update VK credentials"""
    return await channel_service.update_vk(line_id, tenant_id, credentials)


@channel_router.post("/whatsapp-green")
async def configure_whatsapp_green(
    line_id: uuid.UUID,
    data: CreateWhatsAppGreenSchema,
    tenant_id: uuid.UUID = Depends(check_tenant_access),
    current_user: UserContext = Depends(get_current_user),
    service: ChannelAccountService = Depends(get_channel_service),
):
    res = await service.update_whatsapp_green(line_id, tenant_id, data.id_instance, data.api_token)
    log.info(f"channel_router configure_whatsapp_green res {res}")
    return {"status": "ok", "line_id": res.line_id}


@channel_router.post("/whatsapp-green/qr")
async def get_whatsapp_qr(
    line_id: uuid.UUID,
    data: CreateWhatsAppGreenSchema,
    tenant_id: uuid.UUID = Depends(check_tenant_access),
    service: ChannelAccountService = Depends(get_channel_service),
):
    """Получить QR-код от Green API"""
    if data.id_instance and data.api_token:
        qr_data = await service.get_qr_from_green(data.id_instance, data.api_token)
    else:
        qr_data = await service.get_pending_qr(line_id, tenant_id)
    return {"qr": qr_data}


@channel_router.post("/whatsapp-green/connect")
async def connect_whatsapp_green(
    line_id: uuid.UUID,
    tenant_id: uuid.UUID = Depends(check_tenant_access),
    current_user: UserContext = Depends(get_current_user),
    service: ChannelAccountService = Depends(get_channel_service),
):
    qr_data = await service.connect_whatsapp_green(line_id, tenant_id)
    return {"qr": qr_data}


@channel_router.post("/telegram-user/auth/start")
async def telegram_user_auth_start(
    phone: str,
    tenant_id: uuid.UUID = Depends(check_tenant_access),
    service: ChannelAccountService = Depends(get_channel_service),
):
    return await service.tg_connector_call("POST", "/auth/start", json={"phone": phone})


@channel_router.post("/telegram-user/auth/check")
async def telegram_user_auth_check(
    phone: str,
    code: str,
    tenant_id: uuid.UUID = Depends(check_tenant_access),
    service: ChannelAccountService = Depends(get_channel_service),
):
    return await service.tg_connector_call(
        "POST", "/auth/check", params={"phone": phone, "code": code}
    )


@channel_router.post("/telegram-user/qr/start")
async def telegram_user_qr_start(
    tenant_id: uuid.UUID = Depends(check_tenant_access),
    service: ChannelAccountService = Depends(get_channel_service),
):
    return await service.tg_connector_call("POST", "/auth/qr/start")


@channel_router.get("/telegram-user/qr/status")
async def telegram_user_qr_status(
    token: str,
    tenant_id: uuid.UUID = Depends(check_tenant_access),
    service: ChannelAccountService = Depends(get_channel_service),
):
    return await service.tg_connector_call("GET", "/auth/qr/status", params={"token": token})


@channel_router.post("/waba")
async def configure_waba(
    line_id: uuid.UUID,
    data: CreateWabaSchema,
    tenant_id: uuid.UUID = Depends(check_tenant_access),
    current_user: UserContext = Depends(get_current_user),
    service: ChannelAccountService = Depends(get_channel_service),
):
    res = await service.update_waba(line_id, tenant_id, data.api_key)
    log.info(f"channel_router configure_waba res {res}")
    return {"status": "ok", "line_id": res.line_id}


@channel_router.post("/cleanup")
async def cleanup_line(
    line_id: uuid.UUID,
    tenant_id: uuid.UUID = Depends(check_tenant_access),
    current_user: UserContext = Depends(get_current_user),
    cleanup_service: CleanupService = Depends(get_cleanup_service),
    channel_service: ChannelAccountService = Depends(get_channel_service),
):
    accounts = await channel_service.get_accounts(line_id, tenant_id)
    for account in accounts:
        await cleanup_service.cleanup_line(line_id, channel_type=account.channel_type)
    return {"status": "ok"}


'''
Needs to move to connector service, it's shouldn't belong to account service 
@channel_router.patch("/state", response_model=ChannelAccountResponse)
async def update_channel_state(
        line_id: uuid.UUID,
        data: ChannelAccountUpdate,
        current_user: UserContext = Depends(get_current_user),
        tenant_id: uuid.UUID = Depends(check_tenant_access),
        channel_service: ChannelAccountService = Depends(get_channel_service)
) -> ChannelAccountResponse:
    """Update channel state (connection status, etc.)"""
    if data.state_json is None:
        from fastapi import HTTPException
        raise HTTPException(status_code=400, detail="state_json is required")

    return await channel_service.update_state(line_id, tenant_id, data.state_json)
'''
