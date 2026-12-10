"""Токены приглашений сотрудников."""

import hashlib
import secrets
import uuid

from core.config import settings
from core.redis import rdb


def invite_key(token: str) -> str:
    return f"invite:{hashlib.sha256(token.encode()).hexdigest()}"


async def create_invite_token(user_id: uuid.UUID | str) -> str:
    """Одноразовый токен приглашения. В Redis хранится только его хеш."""
    token = secrets.token_urlsafe(32)
    await rdb.setex(
        invite_key(token),
        settings.invite_token_expire_hours * 3600,
        str(user_id),
    )
    return token