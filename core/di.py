from collections.abc import AsyncIterable
from sqlalchemy.ext.asyncio import AsyncSession

from dishka import Provider, Scope, provide

from core.database import get_db
from repo.chat_repo import ChatRepository
# Сюда же потом добавишь остальные общие репы из mono/repo/

class CoreProvider(Provider):
    scope = Scope.REQUEST

    @provide
    async def provide_db(self) -> AsyncIterable[AsyncSession]:
        async for session in get_db():
            yield session

    chat_repo = provide(ChatRepository)
    
    # Сюда же можно добавить общие репы из корня монорепы:
    # user_repo = provide(UserRepository)
