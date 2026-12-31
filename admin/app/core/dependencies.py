"""FastAPI dependencies for admin service."""

from typing import Annotated

import jwt
from fastapi import Depends, HTTPException, status

from core.config import settings
from core.cookies import get_access_token
from core.revocation import is_revoked


def decode_token(token: str) -> dict | None:
    try:
        payload = jwt.decode(
            token,
            settings.secret_key,
            algorithms=[settings.algorithm],
        )
        if payload.get("type") != "access":
            return None
        return payload
    except jwt.PyJWTError:
        return None


async def get_current_admin(
    token: Annotated[str, Depends(get_access_token)],
) -> dict:
    payload = decode_token(token)

    if payload is None or await is_revoked(
        payload.get("sub"), payload.get("tenant_id"), payload.get("iat"), payload.get("sid")
    ):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or expired token",
        )

    if payload.get("role") != "admin":
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Admin access required",
        )

    return payload


AdminUser = Annotated[dict, Depends(get_current_admin)]