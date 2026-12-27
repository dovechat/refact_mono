"""dishka-провайдер уведомлений, сессию передаёт вызывающий код."""

from dishka import Provider, Scope, from_context, make_async_container, provide
from sqlalchemy.ext.asyncio import AsyncSession

from notification.notification_repo import (
    NotificationLogRepository,
    NotificationSettingsRepository,
)
from notification.notification_service import NotificationService
from repo.line_repo import LineRepository


class NotificationProvider(Provider):
    scope = Scope.REQUEST

    session = from_context(provides=AsyncSession, scope=Scope.REQUEST)
    line_repo = provide(LineRepository)
    log_repo = provide(NotificationLogRepository)
    settings_repo = provide(NotificationSettingsRepository)
    notification_service = provide(NotificationService)


container = make_async_container(NotificationProvider())
