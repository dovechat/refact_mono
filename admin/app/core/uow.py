"""Unit of Work for admin service."""

from sqlalchemy.ext.asyncio import AsyncSession

from app.repositories.audit_repo import AdminAuditRepository
from app.repositories.billing_repo import (
    AdminBillingRepository,
    BalanceRepository,
    TariffRepository,
)
from app.repositories.instance_repo import AdminInstanceRepository
from app.repositories.line_repo import AdminChannelAccountRepository, AdminLineRepository
from app.repositories.tenant_repo import AdminTenantRepository, AdminUserRepository
from repo.membership_repo import MembershipRepository


class AdminUnitOfWork:
    """Объединяет репозитории в рамках одной сессии БД."""

    def __init__(
        self,
        session: AsyncSession,
        *,
        audit: AdminAuditRepository,
        billing: AdminBillingRepository,
        balance: BalanceRepository,
        tariff: TariffRepository,
        instance: AdminInstanceRepository,
        channel: AdminChannelAccountRepository,
        line: AdminLineRepository,
        tenant: AdminTenantRepository,
        user: AdminUserRepository,
        membership: MembershipRepository,
    ) -> None:
        self._session = session

        self.tenants = tenant
        self.lines = line
        self.channels = channel
        self.instances = instance
        self.balance = balance
        self.billing = billing
        self.audit = audit
        self.users = user
        self.memberships = membership
        self.tariff = tariff

    @property
    def session(self) -> AsyncSession:
        return self._session

    async def commit(self) -> None:
        await self._session.commit()

    async def rollback(self) -> None:
        await self._session.rollback()
