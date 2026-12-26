from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from dishka import AsyncContainer, Provider, Scope, make_async_container, provide
from sqlalchemy.ext.asyncio import AsyncSession

from tg_connector.app.core.uow import TgConnectorUoW
from core.database import AsyncSessionLocal
from repo.conversation_repo import ConversationRepository
from repo.line_repo import ChannelAccountRepository, LineRepository


class TgConnectorProvider(Provider):
    scope = Scope.REQUEST

    channel_account_repo = provide(ChannelAccountRepository)
    conversation_repo = provide(ConversationRepository)
    line_repo = provide(LineRepository)

    @provide
    async def provide_session(self) -> AsyncIterator[AsyncSession]:
        session = AsyncSessionLocal()
        try:
            yield session
        finally:
            await session.close()


container = make_async_container(TgConnectorProvider())


@asynccontextmanager
async def transaction() -> AsyncIterator[AsyncContainer]:
    """Контейнер запроса с границей транзакции: commit при успехе, rollback при ошибке."""
    async with container() as rc:
        session = await rc.get(AsyncSession)
        async with TgConnectorUoW(session):
            yield rc
