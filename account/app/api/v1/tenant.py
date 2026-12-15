import logging
import uuid

from fastapi import APIRouter, Depends, status
from fastapi.security import HTTPBearer

from dishka.integrations.fastapi import FromDishka, inject

from app.core.dependencies import (
    check_tenant_access,
    check_tenant_manager,
    check_tenant_owner,
)
from app.core.uow import account_transaction
from app.schemas.crm_settings_schemas import CrmSettingsUpdate
from app.schemas.tenant_schemas import (
    BankDetailsRead,
    BankDetailsRUUpdate,
    Tenant,
    TenantResponse,
    TenantUpdate,
)
from app.services.crm_settings_service import CrmSettingsService
from app.services.tenant_services import RequisitsService, TenantCreateService, TenantService
from core.dependencies import get_verified_user
from schemas.auth_schemas import UserContext

log = logging.getLogger("uvicorn.error")

auth_scheme = HTTPBearer()

tenant_router = APIRouter(
    tags=["Tenant"],
    prefix="/tenant",
    dependencies=[Depends(auth_scheme), Depends(account_transaction)],
)


@tenant_router.post("/create", response_model=TenantResponse, status_code=201)
@inject
async def create_tenant_rt(
    tenant_create_service: FromDishka[TenantCreateService],
    data: Tenant,
    current_user: UserContext = Depends(get_verified_user),
) -> TenantResponse:
    """Create tenant"""
    result = await tenant_create_service.create_with_owner(current_user.id, data)
    return result


@tenant_router.get("/{tenant_id}", response_model=TenantResponse)
@inject
async def get_tenant(
    tenant_service: FromDishka[TenantService],
    tenant_id: uuid.UUID = Depends(check_tenant_access),
):
    """Get tenant by ID"""
    return await tenant_service.get_tenant(tenant_id=tenant_id)


@tenant_router.get("/", response_model=list[TenantResponse])
@inject
async def list_tenants(
    tenant_service: FromDishka[TenantService],
    current_user: UserContext = Depends(get_verified_user),
):
    """Get all tenants"""
    return await tenant_service.get_all_tenants(current_user=current_user)


@tenant_router.patch("/{tenant_id}", response_model=TenantResponse)
@inject
async def update_tenant(
    tenant_service: FromDishka[TenantService],
    data: TenantUpdate,
    tenant_id: uuid.UUID = Depends(check_tenant_manager),
) -> Tenant:
    """Update tenant details"""
    return await tenant_service.update_tenant(
        tenant_id=tenant_id, data=data.model_dump(exclude_unset=True)
    )


@tenant_router.delete("/{tenant_id}", status_code=status.HTTP_204_NO_CONTENT)
@inject
async def delete_tenant(
    tenant_service: FromDishka[TenantService],
    tenant_id: uuid.UUID = Depends(check_tenant_owner),
):
    """Delete tenant"""
    await tenant_service.delete_tenant(tenant_id=tenant_id)


@tenant_router.patch("/{tenant_id}/banking/ru", response_model=BankDetailsRead)
@inject
async def update_banking(
    requisits_service: FromDishka[RequisitsService],
    data: BankDetailsRUUpdate,
    tenant_id: uuid.UUID = Depends(check_tenant_manager),
):
    return await requisits_service.update_tenant_banking(
        tenant_id, data.model_dump(exclude_unset=True)
    )


@tenant_router.get("/{tenant_id}/crm-settings")
@inject
async def get_crm_settings(
    service: FromDishka[CrmSettingsService],
    tenant_id: uuid.UUID = Depends(check_tenant_access),
):
    return await service.get(tenant_id)


@tenant_router.patch("/{tenant_id}/crm-settings")
@inject
async def update_crm_settings(
    service: FromDishka[CrmSettingsService],
    body: CrmSettingsUpdate,
    tenant_id: uuid.UUID = Depends(check_tenant_manager),
):
    return await service.upsert(tenant_id, **body.model_dump(exclude_unset=True))
