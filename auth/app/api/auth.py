import logging
import uuid

from fastapi import APIRouter, Body, Depends, HTTPException, Request, Response, status
from fastapi.security import OAuth2PasswordRequestForm
from dishka.integrations.fastapi import FromDishka, inject

from app.core.uow import auth_transaction
from core.cookies import (
    ACCESS_COOKIE,
    REFRESH_COOKIE,
    check_csrf,
    clear_auth_cookies,
    get_access_token,
    set_auth_cookies,
)
from core.dependencies import get_current_user
from core.revocation import revoke_access
from schemas.auth_schemas import (
    ChangePasswordRequest,
    InviteAcceptRequest,
    LoginRequest,
    PasswordForgotRequest,
    PasswordResetRequest,
    RegisterRequest,
    TokenPair,
    UpdateMeRequest,
)
from schemas.auth_schemas import (
    UserContext as User,
)
from app.services.auth_service import AuthService
from app.services.user_service import UserService

log = logging.getLogger("uvicorn.error")

public_router = APIRouter(tags=["Auth"], prefix="/auth", dependencies=[Depends(auth_transaction)])
private_router = APIRouter(
    tags=["Auth"],
    prefix="/auth",
    dependencies=[Depends(get_access_token), Depends(auth_transaction)],
)


@public_router.post("/register", response_model=TokenPair, status_code=status.HTTP_201_CREATED)
@inject
async def register(
    response: Response,
    data: RegisterRequest,
    auth_service: FromDishka[AuthService],
) -> TokenPair:
    """Register new user with creating an organization"""
    tokens = await auth_service.register(
        data=data,
    )
    set_auth_cookies(response, tokens)
    return tokens


@public_router.post("/refresh", response_model=TokenPair)
@inject
async def refresh_token(
    request: Request,
    response: Response,
    auth_service: FromDishka[AuthService],
    refresh_token: str | None = Body(None, embed=True),
):
    from_cookie = not refresh_token
    if not refresh_token:
        refresh_token = request.cookies.get(REFRESH_COOKIE)
        if not refresh_token:
            raise HTTPException(status_code=401, detail="Not authenticated")
        check_csrf(request)
    tokens = await auth_service.refresh(refresh_token)
    set_auth_cookies(response, tokens)
    if from_cookie:
        return TokenPair(access_token="", refresh_token="")
    return tokens


@public_router.post("/logout")
@inject
async def logout(
    request: Request,
    response: Response,
    auth_service: FromDishka[AuthService],
) -> dict:
    header = request.headers.get("authorization", "")
    access = header[7:] if header.lower().startswith("bearer ") else request.cookies.get(ACCESS_COOKIE)
    await auth_service.logout(request.cookies.get(REFRESH_COOKIE), access)
    clear_auth_cookies(response)
    return {"ok": True}


@public_router.post("/invite/accept", response_model=TokenPair)
@inject
async def accept_invite(
    response: Response,
    data: InviteAcceptRequest,
    auth_service: FromDishka[AuthService],
) -> TokenPair:
    """Принять приглашение сотрудника по ссылке из письма"""
    tokens = await auth_service.accept_invite(data.token, data.password)
    set_auth_cookies(response, tokens)
    return tokens


@public_router.post("/password/forgot", status_code=status.HTTP_202_ACCEPTED)
@inject
async def password_forgot(
    data: PasswordForgotRequest,
    auth_service: FromDishka[AuthService],
) -> dict:
    """Запрос кода сброса пароля"""
    await auth_service.request_password_reset(data.email)
    return {"detail": "If the email exists, a code was sent"}


@public_router.post("/password/reset")
@inject
async def password_reset(
    data: PasswordResetRequest,
    auth_service: FromDishka[AuthService],
) -> dict:
    """Смена пароля по коду"""
    await auth_service.reset_password(data.email, data.code, data.new_password)
    return {"detail": "Password changed"}


@public_router.post("/login", response_model=TokenPair)
@inject
async def login(
    response: Response,
    auth_service: FromDishka[AuthService],
    form_data: OAuth2PasswordRequestForm = Depends(),
) -> TokenPair:
    """OAuth2 compatible token login."""
    request = LoginRequest(email=form_data.username, password=form_data.password)

    try:
        tokens = await auth_service.login(request=request)
        set_auth_cookies(response, tokens)
        return tokens
    except HTTPException:
        raise
    except Exception as e:
        log.error(f"!!! --- ERROR --- @public_router.post /login e {e}")
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Incorrect email or password",
            headers={"WWW-Authenticate": "Bearer"},
        )


@private_router.post("/verify")
@inject
async def verify(
    auth_service: FromDishka[AuthService],
    code: str,
    current_user: User = Depends(get_current_user),
):
    """Verify code and return specific error status if throttled"""
    result = await auth_service.verify_code(current_user.id, code)

    if result == "ok":
        return {"status": "activated"}

    if result == "too_fast":
        raise HTTPException(status_code=429, detail="Too many requests")
    if result == "already_activated":
        return {"status": "already_activated"}  # Use return for 200 OK
    if result == "invalid_code":
        raise HTTPException(status_code=400, detail="Invalid code")
    if result == "user_not_found":
        raise HTTPException(status_code=404, detail="User not found")

    raise HTTPException(status_code=400, detail="Invalid or expired code")


@private_router.post("/switch-tenant")
@inject
async def switch_tenant(
    request: Request,
    response: Response,
    auth_service: FromDishka[AuthService],
    tenant_id: uuid.UUID | None = None,
    current_user: User = Depends(get_current_user),
):
    tokens = await auth_service.switch_context(current_user.id, tenant_id, current_user.sid)
    set_auth_cookies(response, tokens)
    if not request.headers.get("authorization", "").lower().startswith("bearer "):
        return TokenPair(access_token="", refresh_token="")
    return tokens


@private_router.get("/session")
async def get_session(current_user: User = Depends(get_current_user)) -> dict:
    return {"tenant_id": current_user.tenant_id}


@private_router.get("/users/me")
@inject
async def get_me(
    user_service: FromDishka[UserService],
    current_user: User = Depends(get_current_user),
):
    user = await user_service.get_me(current_user.id)
    return {
        "id": str(user.id),
        "email": user.email,
        "role": user.role,
        "status": user.status,
        "full_name": user.full_name,
        "phone": user.phone,
        "created_at": user.created_at.isoformat() if user.created_at else None,
    }


@private_router.patch("/users/me")
@inject
async def update_me(
    user_service: FromDishka[UserService],
    data: UpdateMeRequest,
    current_user: User = Depends(get_current_user),
):
    user = await user_service.update_me(current_user.id, data.full_name, data.phone)
    return {
        "id": str(user.id),
        "email": user.email,
        "role": user.role,
        "status": user.status,
        "full_name": user.full_name,
        "phone": user.phone,
        "created_at": user.created_at.isoformat() if user.created_at else None,
    }


@private_router.post("/users/me/password")
@inject
async def change_password(
    user_service: FromDishka[UserService],
    data: ChangePasswordRequest,
    current_user: User = Depends(get_current_user),
):
    await user_service.change_password(current_user.id, data.password, data.password_confirm)
    await revoke_access(current_user.id)
    return {"ok": True}
