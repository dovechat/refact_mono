import logging

import httpx
from sqlalchemy.ext.asyncio import AsyncSession

from app.schemas.chat_schemas import MessageCreate
from app.senders.base import BaseSender
from core.config import settings
from notification.notification_caller import notify_connection_error

log = logging.getLogger(__name__)


class BrokenFilesError(Exception):
    pass


class TelegramUserSender(BaseSender):
    def __init__(self):
        self.line_id = None
        self.conv_id = None
        self.db = None

    def extract_msg_id(self, result) -> str | None:
        return result.get("channel_msg_id") if result else None

    def set_line_id(self, line_id):
        self.line_id = line_id

    def set_conv_id(self, conv_id):
        self.conv_id = conv_id

    async def send_(self, action: str, payload: dict, db: AsyncSession = None):
        try:
            async with httpx.AsyncClient(timeout=120) as client:
                response = await client.post(
                    f"{settings.tg_connector_url}/{action}",
                    json=payload,
                    headers={"X-Internal-Token": settings.internal_api_token},
                )
                if response.status_code == 422 and action == "send":
                    detail = response.json().get("detail")
                    if isinstance(detail, str):
                        raise BrokenFilesError(detail)
                response.raise_for_status()
                result = response.json()
                if not result.get("status") or result.get("status") not in (
                    "sent",
                    "edited",
                    "deleted",
                ):
                    raise Exception(f"Telegram API error: {result}")
                return result

        except BrokenFilesError:
            raise

        except Exception as e:
            log.error(f"TelegramUserSender.send failed: {e}")
            try:
                await notify_connection_error(
                    self.line_id,
                    channel_type="telegram_user",
                    db=db or self.db,
                )
            except Exception as ne:
                log.error(f"notify_connection_error failed: {ne}")
            raise

    async def send(self, data: MessageCreate, db: AsyncSession = None) -> dict:
        self.db = db
        return await self.send_(
            action="send",
            payload={
                "line_id": str(self.line_id),
                "phone": data.phone,
                "text": data.text,
                "media": data.media,
            },
        )

    async def edit(self, channel_msg_id: str, phone: str, text: str, db: AsyncSession = None):
        # return await self.listener.edit_message_user(
        #     str(self.conv_id), phone, channel_msg_id, text
        # )
        self.db = db or self.db
        return await self.send_(
            action="edit",
            payload={
                "line_id": str(self.line_id),
                "phone": phone,
                "channel_msg_id": channel_msg_id,
                "text": text,
            },
        )

    async def delete(self, channel_msg_id: str, phone: str, db: AsyncSession = None):
        # return await self.listener.delete_message_user(self.line_id, phone, channel_msg_id)
        self.db = db or self.db
        return await self.send_(
            action="delete",
            payload={
                "line_id": str(self.line_id),
                "phone": phone,
                "channel_msg_id": channel_msg_id,
            },
        )
