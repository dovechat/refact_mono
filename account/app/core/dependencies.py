import uuid

from fastapi import Depends, HTTPException

from core.dependencies import get_current_user
from schemas.auth_schemas import UserContext
from services.access_policy import (
    TENANT_ACCESS_ROLES,
    TENANT_MANAGER_ROLES,
    TENANT_OWNER_ROLES,
    TenantPolicy,
)


def _policy(current_user: UserContext) -> TenantPolicy:
    return TenantPolicy(current_user.role, current_user.tenant_id, current_user.member)


def _check_tenant(
    tenant_id: uuid.UUID,
    current_user: UserContext,
    allowed: tuple[str, ...],
    detail: str,
) -> uuid.UUID:
    policy = _policy(current_user)
    if policy.is_system_admin():
        return tenant_id
    if not policy.in_tenant(tenant_id):
        raise HTTPException(status_code=403, detail="Token tenant_id mismatch")
    if not policy.has_member_role(allowed):
        raise HTTPException(status_code=403, detail=detail)
    return tenant_id


def check_tenant_access(
    tenant_id: uuid.UUID, current_user: UserContext = Depends(get_current_user)
):
    return _check_tenant(
        tenant_id, current_user, TENANT_ACCESS_ROLES, "No membership in tenant"
    )


def check_tenant_manager(
    tenant_id: uuid.UUID, current_user: UserContext = Depends(get_current_user)
):
    return _check_tenant(
        tenant_id, current_user, TENANT_MANAGER_ROLES, "Owner or admin role required"
    )


def check_tenant_owner(tenant_id: uuid.UUID, current_user: UserContext = Depends(get_current_user)):
    return _check_tenant(tenant_id, current_user, TENANT_OWNER_ROLES, "Owner role required")


def require_system_admin(current_user: UserContext = Depends(get_current_user)) -> UserContext:
    if not _policy(current_user).is_system_admin():
        raise HTTPException(status_code=403, detail="System admin role required")
    return current_user
