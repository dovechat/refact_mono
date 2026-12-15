import logging
import uuid

from fastapi import APIRouter, Depends, status
from fastapi.security import HTTPBearer
from pydantic import ValidationError

from dishka.integrations.fastapi import FromDishka, inject

from app.core.dependencies import check_tenant_access
from app.core.uow import account_transaction
from app.schemas.line_schemas import (
    ChannelCreate,
    ChannelRenew,
    LineCreate,
    LineListResponse,
    LineResponse,
    LineUpdate,
)
from app.services.line_service import LineService
from core.dependencies import get_current_user
from schemas.auth_schemas import UserContext

log = logging.getLogger("uvicorn.error")
log.setLevel(logging.DEBUG)
auth_scheme = HTTPBearer()

line_router = APIRouter(
    tags=["Lines"],
    prefix="/tenants/{tenant_id}/lines",
    dependencies=[Depends(auth_scheme), Depends(account_transaction)],
)

# def check_tenant_access(
#     tenant_id: uuid.UUID, current_user: UserContext = Depends(get_current_user)
# ):
#    if current_user.tenant_id != tenant_id:
#        from fastapi import HTTPException
#        raise HTTPException(status_code=403, detail="Token tenant_id mismatch")
#    return tenant_id


@line_router.post("/", response_model=LineResponse, status_code=status.HTTP_201_CREATED)
@inject
async def create_line(
    line_service: FromDishka[LineService],
    data: LineCreate,
    tenant_id: uuid.UUID = Depends(check_tenant_access),
    current_user: UserContext = Depends(get_current_user),
) -> LineResponse:
    try:
        return await line_service.create_line(tenant_id, data)
    except ValidationError as e:
        log.debug(
            "create_line validation error: %s", [(err["loc"], err["type"]) for err in e.errors()]
        )
        raise


@line_router.get("/", response_model=list[LineListResponse])
@inject
async def list_lines(
    line_service: FromDishka[LineService],
    current_user: UserContext = Depends(get_current_user),
    tenant_id: uuid.UUID = Depends(check_tenant_access),
) -> list[LineListResponse]:
    log.info(f"******** router lines current_user.tenant_id {current_user.tenant_id}")
    return await line_service.get_lines(tenant_id)


@line_router.get("/{line_id}", response_model=LineResponse)
@inject
async def get_line(
    line_service: FromDishka[LineService],
    line_id: uuid.UUID,
    current_user: UserContext = Depends(get_current_user),
    tenant_id: uuid.UUID = Depends(check_tenant_access),
) -> LineResponse:
    return await line_service.get_line(line_id, tenant_id)


@line_router.patch("/{line_id}", response_model=LineResponse)
@inject
async def update_line(
    line_service: FromDishka[LineService],
    line_id: uuid.UUID,
    data: LineUpdate,
    tenant_id: uuid.UUID = Depends(check_tenant_access),
    current_user: UserContext = Depends(get_current_user),
) -> LineResponse:
    return await line_service.update_line(line_id, tenant_id, data)


@line_router.delete("/{line_id}", status_code=status.HTTP_204_NO_CONTENT)
@inject
async def delete_line(
    line_service: FromDishka[LineService],
    line_id: uuid.UUID,
    tenant_id: uuid.UUID = Depends(check_tenant_access),
    current_user: UserContext = Depends(get_current_user),
) -> None:
    await line_service.delete_line(line_id, tenant_id)


@line_router.post("/{line_id}/channels", status_code=status.HTTP_201_CREATED)
@inject
async def add_channel(
    line_service: FromDishka[LineService],
    line_id: uuid.UUID,
    data: ChannelCreate,
    tenant_id: uuid.UUID = Depends(check_tenant_access),
    current_user: UserContext = Depends(get_current_user),
):
    return await line_service.add_channel(line_id, tenant_id, data, current_user)


@line_router.post("/{line_id}/channels/renew", status_code=status.HTTP_200_OK)
@inject
async def renew_channel(
    line_service: FromDishka[LineService],
    line_id: uuid.UUID,
    data: ChannelRenew,
    tenant_id: uuid.UUID = Depends(check_tenant_access),
    current_user: UserContext = Depends(get_current_user),
):
    return await line_service.renew_channel(line_id, tenant_id, data)
