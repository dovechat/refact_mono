"""Auth cookies."""

from fastapi import Depends, HTTPException, Request, Response
from fastapi.security import OAuth2PasswordBearer

from core.config import settings

ACCESS_COOKIE = "access_token"
REFRESH_COOKIE = "refresh_token"
CSRF_HEADER = "x-requested-with"

oauth2_scheme = OAuth2PasswordBearer(
    tokenUrl="/api/v1/auth/login", auto_error=False
)


def check_csrf(request: Request) -> None:
    if request.method not in ("GET", "HEAD", "OPTIONS") and \
            CSRF_HEADER not in request.headers:
        raise HTTPException(status_code=403, detail="CSRF check failed")


def get_access_token(
    request: Request, header: str | None = Depends(oauth2_scheme)
) -> str:
    if header:
        return header
    token = request.cookies.get(ACCESS_COOKIE)
    if not token:
        raise HTTPException(
            status_code=401,
            detail="Not authenticated",
            headers={"WWW-Authenticate": "Bearer"},
        )
    check_csrf(request)
    return token


def set_auth_cookies(response: Response, tokens: dict[str, str]) -> None:
    common = {"httponly": True, "secure": True, "samesite": "lax"}
    response.set_cookie(
        ACCESS_COOKIE,
        tokens["access_token"],
        max_age=settings.access_token_expire_minutes * 60,
        path="/",
        **common,
    )
    response.set_cookie(
        REFRESH_COOKIE,
        tokens["refresh_token"],
        max_age=settings.refresh_token_expire_days * 86400,
        path="/auth",
        **common,
    )


def clear_auth_cookies(response: Response) -> None:
    response.delete_cookie(ACCESS_COOKIE, path="/")
    response.delete_cookie(REFRESH_COOKIE, path="/auth")
