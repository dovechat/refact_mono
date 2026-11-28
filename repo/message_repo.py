import uuid

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from models.messages import Media, Message
from repo.base import BaseRepository


class MessageRepository(BaseRepository[Message]):
    """Repository for message operations"""

    def __init__(self, session: AsyncSession):
        super().__init__(Message, session)

    async def get_media_ids_by_conversation(
        self, conversation_id: uuid.UUID
    ) -> list[str]:
        result = await self.session.execute(
            select(Media.id)
            .join(Message, Message.id == Media.message_id)
            .where(Message.conversation_id == conversation_id)
        )
        return [str(media_id) for media_id in result.scalars().all()]

    async def get_message_by_crm_message_id(
            self,
            conv_id: str,
            bx_message_id: str,
    ) -> Message | None:
        query = select(Message).where(
            Message.conversation_id == conv_id,
            Message.raw_content.op("->>")("crm_message_id") == bx_message_id,
        )
        result = await self.session.execute(query)
        return result.scalar_one_or_none()

    async def update_by_id(self, message_id: str, **data):
        instance = await self.get_by_id(message_id)
        return await self.update(instance, **data)


class MediaRepository(BaseRepository[Media]):
    def __init__(self, session: AsyncSession):
        super().__init__(Media, session)

    async def get_by_message_id(self, message_id: int) -> list[Media]:
        return await self.get_multi(filters={"message_id": message_id})