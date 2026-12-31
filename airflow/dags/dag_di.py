"""dishka-провайдеры для DAG."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from dishka import AsyncContainer, Provider, Scope, make_async_container, provide
from sqlalchemy.ext.asyncio import AsyncSession

from core.database import engine, get_session
from notification.di import NotificationProvider
from repo.billing_repo import (
    BalanceLedgerRepository,
    BalanceRepository,
    TariffRepository,
)
from repo.conversation_repo import ConversationRepository
from repo.instance_repo import InstanceRepository
from repo.line_repo import ChannelAccountRepository, LineRepository
from repo.membership_repo import MembershipRepository
from repo.message_repo import MessageRepository
from repo.user import UserRepository
from services.billing_service import BillingService
from services.cleanup_service import CleanupService
from services.line_service import LineService


class DagProvider(Provider):
    scope = Scope.REQUEST

    balance_ledger_repo = provide(BalanceLedgerRepository)
    balance_repo = provide(BalanceRepository)
    channel_account_repo = provide(ChannelAccountRepository)
    cleanup_service = provide(CleanupService)
    conversation_repo = provide(ConversationRepository)
    instance_repo = provide(InstanceRepository)
    line_service = provide(LineService)
    membership_repo = provide(MembershipRepository)
    message_repo = provide(MessageRepository)
    tariff_repo = provide(TariffRepository)
    user_repo = provide(UserRepository)

    @provide
    def billing_service(
        self,
        line_repo: LineRepository,
        balance_repo: BalanceRepository,
        ledger_repo: BalanceLedgerRepository,
        tariff_repo: TariffRepository,
        channel_account_repo: ChannelAccountRepository,
    ) -> BillingService:
        return BillingService(
            line_repo=line_repo,
            balance_repo=balance_repo,
            ledger_repo=ledger_repo,
            tariff_repo=tariff_repo,
            channel_account_repo=channel_account_repo,
        )


container = make_async_container(NotificationProvider(), DagProvider())


@asynccontextmanager
async def transaction() -> AsyncIterator[AsyncContainer]:
    try:
        async with get_session() as session:
            async with container(context={AsyncSession: session}) as rc:
                yield rc
    finally:
        await engine.dispose()
