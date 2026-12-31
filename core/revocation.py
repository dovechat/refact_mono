import time
import uuid

from core.config import settings
from core.redis import rdb


def _key(user_id: str | uuid.UUID, tenant_id: str | uuid.UUID | None = None) -> str:
    if tenant_id:
        return f"revoked:{user_id}:{tenant_id}"
    return f"revoked:{user_id}"


def _session_key(sid: str) -> str:
    return f"revoked_sid:{sid}"


def _ttl() -> int:
    return settings.refresh_token_expire_days * 86400 + 60


async def revoke_access(user_id: str | uuid.UUID, tenant_id: str | uuid.UUID | None = None) -> None:
    """Все access- и refresh-токены, выданные до этого момента, перестают работать.
    С tenant_id: только токены этого пользователя в этом тенанте."""
    await rdb.set(_key(user_id, tenant_id), int(time.time()), ex=_ttl())


async def revoke_session(sid: str) -> None:
    """Отключает токены одной сессии (выход на одном устройстве)."""
    await rdb.set(_session_key(sid), 1, ex=_ttl())


async def is_revoked(
    user_id: str | uuid.UUID,
    tenant_id: str | uuid.UUID | None,
    issued_at: int | None,
    sid: str | None = None,
) -> bool:
    if sid and await rdb.get(_session_key(sid)):
        return True
    keys = [_key(user_id)]
    if tenant_id:
        keys.append(_key(user_id, tenant_id))
    values = await rdb.mget(keys)
    for value in values:
        if value is None:
            continue
        if issued_at is None or int(value) > int(issued_at):
            return True
    return False