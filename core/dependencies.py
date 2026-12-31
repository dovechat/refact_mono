import json
import logging

import jwt
from dishka.integrations.fastapi import FromDishka, inject
from fastapi import Depends, HTTPException
from core.cookies import get_access_token
from fastapi.security import OAuth2PasswordBearer
from jwt.exceptions import InvalidTokenError

from core.redis import rdb
from core.revocation import is_revoked
from core.security import ALGORITHMS, SECRET_KEY
from repo.user import UserRepository
from schemas.auth_schemas import TokenPayload, UserContext

log = logging.getLogger("uvicorn.error")

oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/api/v1/auth/login")


@inject
async def get_current_user(
    user_repo: FromDishka[UserRepository],
    token: str = Depends(get_access_token),
) -> UserContext:
    """Validate JWT token and return current user context."""
    credentials_exception = HTTPException(
        status_code=401,
        detail="Could not validate credentials",
        headers={"WWW-Authenticate": "Bearer"},
    )

    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHMS])
        token_data = TokenPayload(**payload)
    except InvalidTokenError:
        raise credentials_exception

    if token_data.type != "access":
        raise credentials_exception

    if await is_revoked(token_data.sub, token_data.tenant_id, token_data.iat, token_data.sid):
        raise credentials_exception

    cache_key = f"user:{token_data.sub}"

    cached_user = await rdb.get(cache_key)
    user_data = json.loads(cached_user) if cached_user else None

    if not user_data or "status" not in user_data:
        user = await user_repo.get_by_id(token_data.sub)

        if not user:
            raise credentials_exception

        user_data = {
            "id": str(user.id),
            "email": user.email,
            "status": getattr(user.status, "value", user.status),
        }

        await rdb.setex(
            cache_key,
            300,
            json.dumps(user_data),
        )

    return UserContext(
        id=user_data["id"],
        email=user_data["email"],
        status=user_data["status"],
        role=token_data.role,
        member=token_data.member,
        tenant_id=token_data.tenant_id,
        sid=token_data.sid,
    )


async def get_verified_user(
    current_user: UserContext = Depends(get_current_user),
) -> UserContext:
    """Current user, only if the account is verified and not blocked."""
    if current_user.status not in ("trial", "active"):
        raise HTTPException(
            status_code=403,
            detail="Account is not verified",
        )
    return current_user