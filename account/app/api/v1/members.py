from typing import List
from uuid import UUID

from dishka.integrations.fastapi import FromDishka, inject
from fastapi import APIRouter, Depends

from app.core.dependencies import check_tenant_access, check_tenant_manager
from app.core.uow import account_transaction
from app.schemas.member_schemas import (
    LinePermissionCreate,
    LinePermissionResponse,
    MemberCreate,
    MemberResponse,
)
from app.services.member_service import MemberService

members_router = APIRouter(
    prefix="/tenants/{tenant_id}/members",
    tags=["members"],
    dependencies=[Depends(account_transaction)],
)


@members_router.post("", response_model=MemberResponse, status_code=201)
@inject
async def add_member(
    service: FromDishka[MemberService],
    data: MemberCreate,
    tenant_id: UUID = Depends(check_tenant_manager),
):
    """Добавить сотрудника в тенант"""
    return await service.add_member(tenant_id, data)


@members_router.get("", response_model=List[MemberResponse])
@inject
async def list_members(
    service: FromDishka[MemberService],
    skip: int = 0,
    limit: int = 100,
    tenant_id: UUID = Depends(check_tenant_access),
):
    """Список сотрудников тенанта"""
    return await service.list_members(tenant_id, skip, limit)


@members_router.delete("/{user_id}", status_code=204)
@inject
async def remove_member(
    service: FromDishka[MemberService],
    user_id: UUID,
    tenant_id: UUID = Depends(check_tenant_manager),
):
    """Удалить сотрудника из тенанта"""
    await service.remove_member(tenant_id, user_id)
    return None


@members_router.post(
    "/line-permissions",
    response_model=LinePermissionResponse,
    status_code=201,
)
@inject
async def add_line_permission(
    service: FromDishka[MemberService],
    data: LinePermissionCreate,
    tenant_id: UUID = Depends(check_tenant_manager),
):
    """Выдать доступ к линии"""
    return await service.add_line_permission(tenant_id, data)


@members_router.get(
    "/line-permissions",
    response_model=List[LinePermissionResponse],
)
@inject
async def get_line_permissions(
    service: FromDishka[MemberService],
    user_id: UUID,
    tenant_id: UUID = Depends(check_tenant_access),
):
    """Получить список доступов к линиям для сотрудника"""
    return await service.get_line_permissions(tenant_id, user_id)


@members_router.delete(
    "/line-permissions/{user_id}/{line_id}",
    status_code=204,
)
@inject
async def remove_line_permission(
    service: FromDishka[MemberService],
    user_id: UUID,
    line_id: UUID,
    tenant_id: UUID = Depends(check_tenant_manager),
):
    """Отозвать доступ к линии"""
    await service.remove_line_permission(tenant_id, user_id, line_id)
    return None
