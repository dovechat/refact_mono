import logging
import random

import httpx
from sqlalchemy.ext.asyncio import AsyncSession

from app.schemas.chat_schemas import MessageCreate
from app.senders.base import BaseSender
from services.storage_service import StorageService

log = logging.getLogger(__name__)


class VKSender(BaseSender):
    def __init__(self, storage: StorageService):
        self.storage = storage
        self.listener = None
        self.creds = None
        self.line_id = None

    def extract_msg_id(self, result) -> str | None:
        log.info(f"VK extract_msg_id result={result} type={type(result)}")
        if not result:
            return None
        return str(result) if isinstance(result, int) else result.get("message_id")

    def set_listener(self, listener):
        self.listener = listener

    def set_creds(self, creds: dict):
        self.creds = creds

    def set_line_id(self, line_id):
        self.line_id = line_id

    async def send(self, data: MessageCreate, db: AsyncSession = None) -> dict:
        from app.consumers.vk import VkConnection
        conn = VkConnection(access_token=self.creds["access_token"], line_id=self.line_id, db=db)

        # random_id должен быть int; если message_id нет — генерируем
        random_id = data.message_id if data.message_id is not None else random.randint(1, 2**31)

        clean_phone = data.phone.lstrip("+")

        log.info(f"peer_id={int(clean_phone)}")

        if data.media:
            attachments = []
            for m in data.media:
                file_url = self.storage.presigned_url(m["id"])
                async with httpx.AsyncClient() as client:
                    resp = await client.get(file_url)
                    resp.raise_for_status()
                    file_bytes = resp.content
                mime_type = m.get("mime_type", "")
                if mime_type.startswith("image/"):
                    attachment = await conn.upload_and_send_photo(
                        int(clean_phone), file_bytes, m.get("file_name", "photo.jpg")
                    )
                else:
                    attachment = await conn.upload_and_send_doc(
                        int(clean_phone), file_bytes, m.get("file_name", "file")
                    )
                attachments.append(attachment)

            return await conn.call(
                "messages.send",
                {
                    "peer_id": int(clean_phone),
                    "message": data.text or "",
                    "attachment": ",".join(attachments),
                    "random_id": random_id,
                },
            )
        else:
            return await conn.send_message(int(clean_phone), data.text, random_id=random_id)

    async def edit(self, channel_msg_id: str, phone: str, text: str) -> dict:
        from app.consumers.vk import VkConnection
        conn = VkConnection(access_token=self.creds["access_token"], line_id=self.line_id)
        clean_phone = phone.lstrip("+")
        return await conn.edit_message(int(clean_phone), int(channel_msg_id), text)

    async def delete(self, channel_msg_id: str, phone: str) -> dict:
        from app.consumers.vk import VkConnection
        conn = VkConnection(access_token=self.creds["access_token"], line_id=self.line_id)
        clean_phone = phone.lstrip("+")
        return await conn.delete_message(int(clean_phone), int(channel_msg_id))