from dishka import Provider, Scope, make_async_container, provide

from app.services.chat_service import ChatService
from app.services.status import StatusService
from app.services.webhook_service import WebhookService
from app.services.websocket_service import WebSocketService
from core.di import CoreProvider


class ChatProvider(Provider):
    scope = Scope.REQUEST

    chat_service = provide(ChatService)
    websocket_service = provide(WebSocketService)
    webhook_service = provide(WebhookService)
    status_service = provide(StatusService)


container = make_async_container(CoreProvider(), ChatProvider())
