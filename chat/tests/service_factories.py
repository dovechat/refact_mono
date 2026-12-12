"""Фабрики сервисов chat для тестов: репозитории собираются поверх переданной сессии."""

from app.repositories.chat_repo import ChatRepository
from app.repositories.line_repo import LineRepository as ChatLineRepository
from app.repositories.message_repo import MessageRepository
from app.repositories.permission_repo import PermissionRepository
from app.services.bot_service import BotService
from app.services.chat_service import ChatService
from app.services.line_service import LineService
from app.services.webhook_service import WebhookService
from app.services.websocket_service import WebSocketService
from repo.instance_repo import InstanceRepository
from repo.line_repo import ChannelAccountRepository, LineRepository
from repo.membership_repo import MembershipRepository
from repo.message_repo import MediaRepository
from repo.tenant_repo import TenantRepository
from services.storage_service import StorageService


def make_chat_service(db) -> ChatService:
    return ChatService(
        db,
        ChannelAccountRepository(db),
        ChatRepository(db),
        MessageRepository(db),
        TenantRepository(db),
        MediaRepository(db),
        LineRepository(db),
        StorageService(),
    )


def make_bot_service(db) -> BotService:
    return BotService(
        db,
        ChannelAccountRepository(db),
        LineRepository(db),
        ChatRepository(db),
        MessageRepository(db),
        MediaRepository(db),
        MembershipRepository(db),
        StorageService(),
    )


def make_line_service(db) -> LineService:
    return LineService(
        PermissionRepository(db), ChatLineRepository(db), ChannelAccountRepository(db)
    )


def make_webhook_service(db) -> WebhookService:
    return WebhookService(
        ChannelAccountRepository(db),
        LineRepository(db),
        ChatRepository(db),
        InstanceRepository(db),
        make_chat_service(db),
    )


def make_websocket_service(db) -> WebSocketService:
    return WebSocketService(db, ChatRepository(db), MessageRepository(db))
