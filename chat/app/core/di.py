from dishka import Provider, Scope, make_async_container, provide

from app.services.bot_service import BotService
from app.services.chat_service import ChatService
from app.services.line_service import LineService
from app.services.status import StatusService
from app.services.webhook_service import WebhookService
from app.services.websocket_service import WebSocketService
from app.repositories.chat_repo import ChatRepository
from app.repositories.line_repo import LineRepository as ChatLineRepository
from app.repositories.message_repo import MessageRepository
from app.repositories.permission_repo import PermissionRepository
from core.di import CoreProvider
from repo.conversation_repo import ConversationRepository
from repo.instance_repo import InstanceRepository
from repo.line_repo import ChannelAccountRepository, LineRepository
from repo.membership_repo import MembershipRepository
from repo.message_repo import MediaRepository
from repo.tenant_repo import TenantRepository
from repo.user import UserRepository
from services.storage_service import StorageService


class ChatProvider(Provider):
    scope = Scope.REQUEST

    chat_service = provide(ChatService)
    bot_service = provide(BotService)
    line_service = provide(LineService)
    websocket_service = provide(WebSocketService)
    webhook_service = provide(WebhookService)
    status_service = provide(StatusService)
    message_repo = provide(MessageRepository)
    channel_account_repo = provide(ChannelAccountRepository)
    line_repo = provide(LineRepository)
    conversation_repo = provide(ConversationRepository)
    chat_repo = provide(ChatRepository)
    chat_line_repo = provide(ChatLineRepository)
    permission_repo = provide(PermissionRepository)
    instance_repo = provide(InstanceRepository)
    membership_repo = provide(MembershipRepository)
    media_repo = provide(MediaRepository)
    tenant_repo = provide(TenantRepository)
    user_repo = provide(UserRepository)
    storage = provide(StorageService, scope=Scope.APP)


container = make_async_container(CoreProvider(), ChatProvider())