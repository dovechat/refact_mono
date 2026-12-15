import logging
import uuid

from fastapi import APIRouter, Depends
from fastapi.security import HTTPBearer

from dishka.integrations.fastapi import FromDishka, inject

from app.core.dependencies import (
    check_tenant_access,
)
from app.core.uow import account_transaction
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
    dependencies=[Depends(auth_scheme), Depends(account_transaction)],
)


@channel_router.get("/", response_model=list[ChannelAccountResponse])
@inject
async def get_channel_accounts(
    channel_service: FromDishka[ChannelAccountService],
    line_id: uuid.UUID,
    current_user: UserContext = Depends(get_current_user),
    tenant_id: uuid.UUID = Depends(check_tenant_access),
) -> list[ChannelAccountResponse]:
    return await channel_service.get_accounts(line_id, tenant_id)


@channel_router.patch("/toggle/{channel_type}")
@inject
async def update_account(
    channel_service: FromDishka[ChannelAccountService],
    line_id: uuid.UUID,
    channel_type: ChannelType,
    tenant_id: uuid.UUID = Depends(check_tenant_access),
):
    return await channel_service.update_account(line_id, tenant_id, channel_type)


@channel_router.patch("/telegram-bot", response_model=ChannelAccountResponse)
@inject
async def update_telegram_bot_credentials(
    channel_service: FromDishka[ChannelAccountService],
    line_id: uuid.UUID,
    credentials: TelegramBotCredentials,
    current_user: UserContext = Depends(get_current_user),
    tenant_id: uuid.UUID = Depends(check_tenant_access),
) -> ChannelAccountResponse:
    """Update Telegram Bot credentials"""
    return await channel_service.update_telegram_bot(line_id, tenant_id, credentials)


@channel_router.patch("/telegram-user", response_model=ChannelAccountResponse)
@inject
async def update_telegram_user_credentials(
    channel_service: FromDishka[ChannelAccountService],
    line_id: uuid.UUID,
    credentials: TelegramUserCredentials,
    current_user: UserContext = Depends(get_current_user),
    tenant_id: uuid.UUID = Depends(check_tenant_access),
) -> ChannelAccountResponse:
    """Update Telegram User credentials"""
    return await channel_service.update_telegram_user(line_id, tenant_id, credentials)


@channel_router.patch("/vk", response_model=ChannelAccountResponse)
@inject
async def update_vk_credentials(
    channel_service: FromDishka[ChannelAccountService],
    line_id: uuid.UUID,
    credentials: VKCredentials,
    current_user: UserContext = Depends(get_current_user),
    tenant_id: uuid.UUID = Depends(check_tenant_access),
) -> ChannelAccountResponse:
    """Update VK credentials"""
    return await channel_service.update_vk(line_id, tenant_id, credentials)


@channel_router.post("/whatsapp-green")
@inject
async def configure_whatsapp_green(
    service: FromDishka[ChannelAccountService],
    line_id: uuid.UUID,
    data: CreateWhatsAppGreenSchema,
    tenant_id: uuid.UUID = Depends(check_tenant_access),
    current_user: UserContext = Depends(get_current_user),
):
    res = await service.update_whatsapp_green(line_id, tenant_id, data.id_instance, data.api_token)
    log.info(f"channel_router configure_whatsapp_green res {res}")
    return {"status": "ok", "line_id": res.line_id}


@channel_router.post("/whatsapp-green/qr")
@inject
async def get_whatsapp_qr(
    service: FromDishka[ChannelAccountService],
    line_id: uuid.UUID,
    data: CreateWhatsAppGreenSchema,
    tenant_id: uuid.UUID = Depends(check_tenant_access),
):
    """Получить QR-код от Green API"""
    if data.id_instance and data.api_token:
        qr_data = await service.get_qr_from_green(data.id_instance, data.api_token)
    else:
        qr_data = await service.get_pending_qr(line_id, tenant_id)
    return {"qr": qr_data}


@channel_router.post("/whatsapp-green/connect")
@inject
async def connect_whatsapp_green(
    service: FromDishka[ChannelAccountService],
    line_id: uuid.UUID,
    tenant_id: uuid.UUID = Depends(check_tenant_access),
    current_user: UserContext = Depends(get_current_user),
):
    qr_data = await service.connect_whatsapp_green(line_id, tenant_id)
    return {"qr": qr_data}


@channel_router.post("/telegram-user/auth/start")
@inject
async def telegram_user_auth_start(
    service: FromDishka[ChannelAccountService],
    phone: str,
    tenant_id: uuid.UUID = Depends(check_tenant_access),
):
    return await service.tg_connector_call("POST", "/auth/start", json={"phone": phone})


@channel_router.post("/telegram-user/auth/check")
@inject
async def telegram_user_auth_check(
    service: FromDishka[ChannelAccountService],
    phone: str,
    code: str,
    tenant_id: uuid.UUID = Depends(check_tenant_access),
):
    return await service.tg_connector_call(
        "POST", "/auth/check", params={"phone": phone, "code": code}
    )


@channel_router.post("/telegram-user/qr/start")
@inject
async def telegram_user_qr_start(
    service: FromDishka[ChannelAccountService],
    tenant_id: uuid.UUID = Depends(check_tenant_access),
):
    return await service.tg_connector_call("POST", "/auth/qr/start")


@channel_router.get("/telegram-user/qr/status")
@inject
async def telegram_user_qr_status(
    service: FromDishka[ChannelAccountService],
    token: str,
    tenant_id: uuid.UUID = Depends(check_tenant_access),
):
    return await service.tg_connector_call("GET", "/auth/qr/status", params={"token": token})


@channel_router.post("/waba")
@inject
async def configure_waba(
    service: FromDishka[ChannelAccountService],
    line_id: uuid.UUID,
    data: CreateWabaSchema,
    tenant_id: uuid.UUID = Depends(check_tenant_access),
    current_user: UserContext = Depends(get_current_user),
):
    res = await service.update_waba(line_id, tenant_id, data.api_key)
    log.info(f"channel_router configure_waba res {res}")
    return {"status": "ok", "line_id": res.line_id}


@channel_router.post("/cleanup")
@inject
async def cleanup_line(
    cleanup_service: FromDishka[CleanupService],
    channel_service: FromDishka[ChannelAccountService],
    line_id: uuid.UUID,
    tenant_id: uuid.UUID = Depends(check_tenant_access),
    current_user: UserContext = Depends(get_current_user),
):
    accounts = await channel_service.get_accounts(line_id, tenant_id)
    for account in accounts:
        await cleanup_service.cleanup_line(line_id, channel_type=account.channel_type)
    return {"status": "ok"}


'''
Needs to move to connector service, it's shouldn't belong to account service 
@channel_router.patch("/state", response_model=ChannelAccountResponse)
@inject
async def update_channel_state(
    channel_service: FromDishka[ChannelAccountService],
        line_id: uuid.UUID,
        data: ChannelAccountUpdate,
        current_user: UserContext = Depends(get_current_user),
        tenant_id: uuid.UUID = Depends(check_tenant_access),
) -> ChannelAccountResponse:
    """Update channel state (connection status, etc.)"""
    if data.state_json is None:
        from fastapi import HTTPException
        raise HTTPException(status_code=400, detail="state_json is required")

    return await channel_service.update_state(line_id, tenant_id, data.state_json)
'''
