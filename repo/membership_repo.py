import uuid
from typing import List, Optional

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from models.tenants import Membership
from repo.base import BaseRepository
from schemas.tenant_schemas import MembershipCreate


class MembershipRepository(BaseRepository[Membership]):
    """Repository for managing memberships."""

    def __init__(self, session: AsyncSession):
        super().__init__(Membership, session)

    async def get_by_tenant(
        self, tenant_id: uuid.UUID, skip: int = 0, limit: int = 100, role: Optional[str] = None
    ) -> List[Membership]:
        """Get all members of a tenant, optionally filtered by role."""
        query = select(Membership).where(Membership.tenant_id == tenant_id)
        if role:
            query = query.where(Membership.role == role)
        result = await self.session.execute(query.offset(skip).limit(limit))
        return list(result.scalars().all())
