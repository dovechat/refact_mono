import logging

from dishka.integrations.fastapi import FromDishka, inject
from fastapi import APIRouter, Depends
from fastapi.security import HTTPBearer

from core.dependencies import get_current_user
from schemas.auth_schemas import UserContext
from schemas.tenant_schemas import TenantResponse
from services.tenant_services import TenantService

log = logging.getLogger("uvicorn.error")

auth_scheme = HTTPBearer()

tenant_router = APIRouter(tags=["Tenant"], prefix="/tenant", dependencies=[Depends(auth_scheme)])


@tenant_router.get("/", response_model=list[TenantResponse])
@inject
async def list_tenants(
    tenant_service: FromDishka[TenantService],
    current_user: UserContext = Depends(get_current_user),
):
    """Get all tenants"""
    return await tenant_service.get_all_tenants(current_user=current_user)