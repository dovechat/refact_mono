"""Abstract CRM provider."""
from abc import ABC, abstractmethod

from models.crm import CrmAccount


class CrmProvider(ABC):
    def __init__(self, conn: CrmAccount):
        self.conn = conn

    @abstractmethod
    async def send_message(
        self,
        conversation_id: str,
        client_phone: str,
        client_name: str,
        text: str,
        message_id: str,
        crm_chat_id: str | None = None,
        media: list[dict] | None = None,
    ) -> dict: ...

    @abstractmethod
    async def handle_webhook(self, data: dict) -> dict: ...

    @abstractmethod
    async def refresh_tokens(self) -> dict:
        """Returns dict with new access_token and refresh_token."""
        ...

    async def edit_message(
        self,
        message_id: str,
        text: str,
        connector_id: str,
        line_id: str,
        user_id: str,
        chat_id: str,
    ) -> dict:
        """Правка сообщения в CRM; по умолчанию не поддерживается."""
        raise NotImplementedError(
            f"{type(self).__name__} does not support edit_message"
        )

    async def delete_message(
        self,
        message_id: str,
        connector_id: str,
        line_id: str,
        user_id: str,
        chat_id: str,
    ) -> dict:
        """Удаление сообщения в CRM; по умолчанию не поддерживается."""
        raise NotImplementedError(
            f"{type(self).__name__} does not support delete_message"
        )