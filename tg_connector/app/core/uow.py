from collections.abc import AsyncIterator

from fastapi import Request
from sqlalchemy.ext.asyncio import AsyncSession

from repo.conversation_repo import ConversationRepository
from repo.line_repo import ChannelAccountRepository


class UnitOfWork:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if exc_type:
            await self.rollback()
        else:
            await self.commit()
        await self.session.close()

    async def commit(self):
        await self.session.commit()

    async def rollback(self):
        await self.session.rollback()


class TgConnectorUoW(UnitOfWork):
    def __init__(self, session: AsyncSession):
        super().__init__(session)
        self.conversations = ConversationRepository(session)
        self.channel_accounts = ChannelAccountRepository(session)


async def tg_connector_transaction(request: Request) -> AsyncIterator[None]:
    """Граница транзакции запроса: commit при успехе, rollback при исключении."""
    session = await request.state.dishka_container.get(AsyncSession)
    async with TgConnectorUoW(session):
        yield
