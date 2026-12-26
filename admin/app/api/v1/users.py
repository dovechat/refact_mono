"""Admin API: users management."""

from uuid import UUID

from fastapi import APIRouter, Query

from dishka.integrations.fastapi import FromDishka, inject

from app.core.dependencies import AdminUser
from app.schemas.admin_schemas import (
    MessageResponse,
    ResetPasswordRequest,
    SetUserStatusRequest,
    UserListResponse,
    UserOut,
)
from app.services.tenant_service import AdminTenantService

router = APIRouter(prefix="/users", tags=["Admin — Users"])


@router.get("", response_model=UserListResponse)
@inject
async def list_users(
    service: FromDishka[AdminTenantService],
    admin: AdminUser,
    skip: int = Query(0, ge=0),
    limit: int = Query(100, ge=1, le=500),
    role: str | None = Query(None),
    status: str | None = Query(None),
    email: str | None = Query(None),
):
    """Список всех пользователей с фильтрацией."""
    return await service.list_users(
        skip=skip,
        limit=limit,
        role=role,
        status=status,
        email=email,
        actor_id=UUID(admin["sub"]),
    )


@router.get("/{user_id}", response_model=UserOut)
@inject
async def get_user(
    user_id: UUID,
    service: FromDishka[AdminTenantService],
    admin: AdminUser,
):
    """Детали пользователя."""
    return await service.get_user(user_id, actor_id=UUID(admin["sub"]))


@router.patch("/{user_id}/status", response_model=MessageResponse)
@inject
async def set_user_status(
    user_id: UUID,
    request: SetUserStatusRequest,
    service: FromDishka[AdminTenantService],
    admin: AdminUser,
):
    """Изменить статус пользователя (active / blocked / pending)."""
    return await service.set_user_status(user_id, request, actor_id=UUID(admin["sub"]))


@router.post("/{user_id}/reset-password", response_model=MessageResponse)
@inject
async def reset_password(
    user_id: UUID,
    request: ResetPasswordRequest,
    service: FromDishka[AdminTenantService],
    admin: AdminUser,
):
    """Принудительный сброс пароля пользователя."""
    return await service.reset_password(user_id, request, actor_id=UUID(admin["sub"]))
