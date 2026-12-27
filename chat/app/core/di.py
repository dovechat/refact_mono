from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from dishka import AsyncContainer, Provider, Scope, make_async_container, provide
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.uow import UnitOfWork
from app.services.bot_service import BotService
from app.services.chat_service import ChatService
from app.services.line_service import LineService
from app.services.status import StatusService
from app.services.webhook_service import WebhookService
from app.repositories.chat_repo import ChatRepository
from app.repositories.line_repo import LineRepository as ChatLineRepository
from app.repositories.message_repo import MessageRepository
from app.repositories.permission_repo import PermissionRepository
from core.database import AsyncSessionLocal
from repo.conversation_repo import ConversationRepository
from repo.instance_repo import InstanceRepository
from repo.line_repo import ChannelAccountRepository, LineRepository
from repo.membership_repo import MembershipRepository
from repo.message_repo import MediaRepository
from repo.tenant_repo import TenantRepository
from repo.user import UserRepository
from services.line_service import LineService as SharedLineService
from services.storage_service import StorageService
from services.tenant_services import TenantService


class ChatProvider(Provider):
    scope = Scope.REQUEST

    bot_service = provide(BotService)
    channel_account_repo = provide(ChannelAccountRepository)
    chat_line_repo = provide(ChatLineRepository)
    chat_repo = provide(ChatRepository)
    chat_service = provide(ChatService)
    conversation_repo = provide(ConversationRepository)
    instance_repo = provide(InstanceRepository)
    line_repo = provide(LineRepository)
    line_service = provide(LineService)
    media_repo = provide(MediaRepository)
    membership_repo = provide(MembershipRepository)
    message_repo = provide(MessageRepository)
    permission_repo = provide(PermissionRepository)
    shared_line_service = provide(SharedLineService)
    status_service = provide(StatusService)
    storage = provide(StorageService, scope=Scope.APP)
    tenant_repo = provide(TenantRepository)
    tenant_service = provide(TenantService)
    user_repo = provide(UserRepository)
    webhook_service = provide(WebhookService)

    @provide
    async def provide_session(self) -> AsyncIterator[AsyncSession]:
        session = AsyncSessionLocal()
        try:
            yield session
        finally:
            await session.close()


container = make_async_container(ChatProvider())



@asynccontextmanager
async def transaction() -> AsyncIterator[AsyncContainer]:
    """Контейнер запроса с границей транзакции: commit при успехе, rollback при ошибке."""
    async with container() as rc:
        session = await rc.get(AsyncSession)
        async with UnitOfWork(session):
            yield rc