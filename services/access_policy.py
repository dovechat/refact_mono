"""Политика доступа к линиям: чистые правила без БД и FastAPI."""

import uuid
from dataclasses import dataclass


@dataclass(frozen=True)
class AccessPolicy:
    role: str
    tenant_id: uuid.UUID | None = None

    def owner_sees_all_lines(self) -> bool:
        return self.role == "owner"

    def can_access_line(
        self,
        line_id: uuid.UUID,
        line_tenant_id: uuid.UUID,
        allowed_line_ids: list[uuid.UUID],
    ) -> bool:
        if self.owner_sees_all_lines():
            return line_tenant_id == self.tenant_id
        return line_id in allowed_line_ids

TENANT_ACCESS_ROLES = ("owner", "admin", "member")
TENANT_MANAGER_ROLES = ("owner", "admin")
TENANT_OWNER_ROLES = ("owner",)


@dataclass(frozen=True)
class TenantPolicy:
    role: str | None
    tenant_id: uuid.UUID | None
    member: str | None

    def is_system_admin(self) -> bool:
        return self.role == "admin"

    def in_tenant(self, tenant_id: uuid.UUID) -> bool:
        return self.tenant_id == tenant_id

    def has_member_role(self, allowed: tuple[str, ...]) -> bool:
        return self.member in allowed


def can_remove_member(member_role: str) -> bool:
    return member_role != "owner"
