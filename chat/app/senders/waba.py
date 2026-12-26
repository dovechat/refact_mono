import logging

from sqlalchemy.ext.asyncio import AsyncSession

from app.schemas.chat_schemas import MessageCreate
from app.senders.base import BaseSender
from core.config import settings

log = logging.getLogger(__name__)


class WabaSender(BaseSender):
    def __init__(self):
        self.listener = None
        self.creds = None

    def extract_msg_id(self, result) -> str | None:
        if not result:
            return None
        return result.get("messages", [{}])[0].get("id")

    def set_listener(self, listener):
        self.listener = listener

    def set_creds(self, creds: dict):
        self.creds = creds

    def set_line_id(self, line_id):
        self.line_id = line_id

    async def send(self, data: MessageCreate, db: AsyncSession = None) -> dict:
        from app.consumers.waba import WabaConnection
        conn = WabaConnection(api_key=self.creds["api_key"], db=db)

        clean_phone = data.phone.lstrip("+")

        if data.media:
            results = []
            for m in data.media:
                file_url = f"{settings.s3_public_base_url}/{m['id']}"
                result = await conn.send_file(
                    clean_phone,
                    file_url,
                    m.get("mime_type") or "application/octet-stream",
                    data.text,
                )
                results.append(result)
            return results[-1] if results else None
        elif data.template:
            return await conn.send_template(
                clean_phone,
                data.template["name"],
                data.template.get("language", "ru"),
                data.template.get("components", []),
            )
        else:
            return await conn.send_message(clean_phone, data.text)

    async def send_template(
        self,
        phone: str,
        template_name: str,
        language: str = "ru",
        components: list | None = None,
        db: AsyncSession = None,
    ) -> dict:
        from app.consumers.waba import WabaConnection
        conn = WabaConnection(api_key=self.creds["api_key"], db=db)
        clean_phone = phone.lstrip("+")
        return await conn.send_template(clean_phone, template_name, language, components)
