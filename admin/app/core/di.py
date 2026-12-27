from collections.abc import AsyncIterator
from dishka import Provider, Scope, make_async_container, provide
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.uow import AdminUnitOfWork
from app.repositories.audit_repo import AdminAuditRepository
from app.repositories.billing_repo import (
    AdminBillingRepository,
    BalanceRepository,
    TariffRepository,
)
from app.repositories.instance_repo import AdminInstanceRepository
from app.repositories.line_repo import (
    AdminChannelAccountRepository,
    AdminLineRepository,
)
from app.repositories.tenant_repo import AdminTenantRepository, AdminUserRepository
from app.services.billing_service import AdminBillingService
from app.services.instance_service import AdminInstanceService
from app.services.line_service import AdminLineService
from app.services.stats_service import AdminAuditService, AdminStatsService
from app.services.tenant_service import AdminTenantService
from core.database import AsyncSessionLocal
from repo.conversation_repo import ConversationRepository
from repo.instance_repo import InstanceRepository as MonoInstanceRepository
from repo.line_repo import ChannelAccountRepository
from repo.membership_repo import MembershipRepository
from repo.message_repo import MessageRepository
from services.cleanup_service import CleanupService


class AdminProvider(Provider):
    scope = Scope.REQUEST

    admin_audit_repo = provide(AdminAuditRepository)
    admin_billing_repo = provide(AdminBillingRepository)
    balance_repo = provide(BalanceRepository)
    tariff_repo = provide(TariffRepository)
    admin_instance_repo = provide(AdminInstanceRepository)
    admin_channel_account_repo = provide(AdminChannelAccountRepository)
    admin_line_repo = provide(AdminLineRepository)
    admin_tenant_repo = provide(AdminTenantRepository)
    admin_user_repo = provide(AdminUserRepository)
    membership_repo = provide(MembershipRepository)
    channel_account_repo = provide(ChannelAccountRepository)
    conversation_repo = provide(ConversationRepository)
    message_repo = provide(MessageRepository)
    mono_instance_repo = provide(MonoInstanceRepository)
    cleanup_service = provide(CleanupService)

    billing_service = provide(AdminBillingService)
    instance_service = provide(AdminInstanceService)
    line_service = provide(AdminLineService)
    stats_service = provide(AdminStatsService)
    audit_service = provide(AdminAuditService)
    tenant_service = provide(AdminTenantService)
    uow = provide(AdminUnitOfWork)

    @provide
    async def provide_session(self) -> AsyncIterator[AsyncSession]:
        session = AsyncSessionLocal()
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise
        finally:
            await session.close()


container = make_async_container(AdminProvider())
