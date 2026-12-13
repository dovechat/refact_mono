import logging
import uuid
from typing import List

from fastapi import HTTPException

from app.repositories.line_repo import LineRepository
from app.repositories.permission_repo import PermissionRepository
from repo.line_repo import ChannelAccountRepository
from services.access_policy import AccessPolicy


log = logging.getLogger(__name__)

class LineService:
    def __init__(
        self,
        permission_repo: PermissionRepository,
        line_repo: LineRepository,
        channel_repo: ChannelAccountRepository,
    ):
        self.permission_repo = permission_repo
        self.line_repo = line_repo
        self.channel_repo = channel_repo

    async def get_user_lines(self, user_id: uuid.UUID, role: str, tenant_id: uuid.UUID) -> List:
        if AccessPolicy(role=role, tenant_id=tenant_id).owner_sees_all_lines():
            log.info(f"Owner {user_id}, all lines for tenant {tenant_id}")
            return await self.line_repo.get_multi(filters={"tenant_id": tenant_id})
        else:
            line_ids = await self.permission_repo.get_user_line_ids(user_id)
            log.info(f"Member {user_id}, line_ids {line_ids}")
            if not line_ids:
                return []
            return await self.line_repo.get_multi(filters={"id": line_ids})

    async def get_line_channels(
        self,
        line_id: uuid.UUID,
        user_id: uuid.UUID | None = None,
        role: str | None = None,
        tenant_id: uuid.UUID | None = None,
    ) -> List:
        """Каналы линии. Доступ проверяется по роли/правам пользователя."""
        log.info(f"Get channels line_id={line_id} user_id={user_id} role={role}")

        line = await self.line_repo.get_by_id(line_id)
        if not line:
            raise HTTPException(status_code=404, detail="Line not found")

        policy = AccessPolicy(role=role, tenant_id=tenant_id)
        line_ids = []
        if not policy.owner_sees_all_lines():
            line_ids = await self.permission_repo.get_user_line_ids(user_id)
        if not policy.can_access_line(line_id, line.tenant_id, line_ids):
            log.error(f"IDOR: user {user_id} has no access to line {line_id}")
            raise HTTPException(status_code=403, detail="Forbidden")

        return await self.channel_repo.get_multi(filters={"line_id": line_id})
