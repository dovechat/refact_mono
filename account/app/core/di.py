from collections.abc import AsyncIterator
from dishka import Provider, Scope, make_async_container, provide
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.uow import TenantMembershipUoW
from app.repositories.billing_repo import (
    BalanceLedgerRepository,
    BalanceRepository,
    PaymentRepository,
    TariffRepository,
)
from app.repositories.line_repo import LineRepository
from app.repositories.membership_repo import MembershipRepository
from app.repositories.notification_repo import NotificationRepository
from app.repositories.permission_repo import PermissionRepository
from app.repositories.tenant_repo import RequisitsRepository, TenantRepository
from app.services.billing_service import BillingService
from app.services.channel_service import ChannelAccountService
from app.services.crm_settings_service import CrmSettingsService
from app.services.line_service import LineService
from app.services.member_service import MemberService
from app.services.notification_service import NotificationService
from app.services.tenant_services import RequisitsService, TenantCreateService, TenantService
from app.services.vk_oauth_service import VKOAuthService
from app.services.webhook_service import WebhookService
from core.database import AsyncSessionLocal
from repo.conversation_repo import ConversationRepository
from repo.crm_repo import CrmAccountRepository, CrmSettingsRepository
from repo.instance_repo import InstanceRepository
from repo.line_repo import ChannelAccountRepository
from repo.message_repo import MessageRepository
from repo.user import UserRepository
from services.cleanup_service import CleanupService


class AccountProvider(Provider):
    scope = Scope.REQUEST

    balance_ledger_repo = provide(BalanceLedgerRepository)
    balance_repo = provide(BalanceRepository)
    billing_service = provide(BillingService)
    channel_account_repo = provide(ChannelAccountRepository)
    channel_service = provide(ChannelAccountService)
    cleanup_service = provide(CleanupService)
    conversation_repo = provide(ConversationRepository)
    crm_account_repo = provide(CrmAccountRepository)
    crm_settings_repo = provide(CrmSettingsRepository)
    crm_settings_service = provide(CrmSettingsService)
    instance_repo = provide(InstanceRepository)
    line_repo = provide(LineRepository)
    line_service = provide(LineService)
    member_service = provide(MemberService)
    membership_repo = provide(MembershipRepository)
    message_repo = provide(MessageRepository)
    notification_repo = provide(NotificationRepository)
    notification_service = provide(NotificationService)
    payment_repo = provide(PaymentRepository)
    permission_repo = provide(PermissionRepository)
    requisits_repo = provide(RequisitsRepository)
    requisits_service = provide(RequisitsService)
    tariff_repo = provide(TariffRepository)
    tenant_create_service = provide(TenantCreateService)
    tenant_repo = provide(TenantRepository)
    tenant_service = provide(TenantService)
    tenant_uow = provide(TenantMembershipUoW)
    user_repo = provide(UserRepository)
    vk_oauth_service = provide(VKOAuthService)
    webhook_service = provide(WebhookService)

    @provide
    async def provide_session(self) -> AsyncIterator[AsyncSession]:
        session = AsyncSessionLocal()
        try:
            yield session
        finally:
            await session.close()


container = make_async_container(AccountProvider())
