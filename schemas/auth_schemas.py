"""Schemas for authentication and authorization"""

import re
import uuid
from enum import Enum
from typing import Annotated

from pydantic import AfterValidator, BaseModel, EmailStr, Field, model_validator

from models.tenants import UserRole

LowerEmail = Annotated[EmailStr, AfterValidator(str.lower)]


class TokenType(str, Enum):
    """Token types"""

    ACCESS = "access"
    REFRESH = "refresh"


class TokenPayload(BaseModel):
    """JWT token payload"""

    sub: str | int | uuid.UUID
    exp: int | None = None
    iat: int | None = None
    type: str
    tenant_id: str | uuid.UUID | None = None
    role: str | None = None
    member: str | None = None
    sid: str | None = None


class TokenPair(BaseModel):
    """Access/refresh token pair"""

    access_token: str
    refresh_token: str
    token_type: str = "bearer"


class LoginRequest(BaseModel):
    """Login request"""

    email: LowerEmail
    password: str


class RefreshTokenRequest(BaseModel):
    """Refresh token request"""

    refresh_token: str


class UserContext(BaseModel):
    """Current user context"""

    id: uuid.UUID
    email: str
    tenant_id: uuid.UUID | None = None
    role: UserRole | None = None
    member: str | None = None
    status: str | None = None
    sid: str | None = None

    def is_owner(self) -> bool:
        """Check if user is admin or owner"""
        return self.role == UserRole.owner

    def is_admin(self) -> bool:
        """Check if user is manager, admin or owner"""
        return self.role in [UserRole.owner, UserRole.admin]

    def is_manager(self) -> bool:
        """Check if user is manager, admin or owner"""
        return self.role in [UserRole.owner, UserRole.admin, UserRole.support]

    def can_modify_resource(self, resource_owner_id: uuid.UUID) -> bool:
        """Check resource modification permissions"""
        if self.is_manager():
            return True
        return self.id == resource_owner_id


def validate_phone(v: str) -> str:
    # Remove everything except digits and plus
    clean = re.sub(r"(?!\+)[^\d]", "", v)
    if not re.match(r"^\+\d{7,15}$", clean):
        raise ValueError("Phone must start with + followed by 7-15 digits")
    return clean


PhoneStr = Annotated[str, AfterValidator(validate_phone)]


class RegisterBase(BaseModel):
    """Base registration"""

    email: LowerEmail
    phone: PhoneStr


class RegisterRequest(RegisterBase):
    """Registration request"""

    ifsms: bool


class SetPasswordRequest(BaseModel):
    password: str = Field(..., min_length=8)


class InviteAcceptRequest(BaseModel):
    """Принять приглашение: токен из ссылки и новый пароль"""

    token: str
    password: str = Field(..., min_length=8)


class RegisterDB(RegisterBase):
    """Registration data for insert into database"""

    password_hash: str


class UpdateMeRequest(BaseModel):
    full_name: str | None = None
    phone: str | None = None


class PasswordForgotRequest(BaseModel):
    """Запрос кода сброса пароля"""

    email: LowerEmail


class PasswordResetRequest(BaseModel):
    """Смена пароля по коду из письма"""

    email: LowerEmail
    code: str = Field(pattern=r"^\d{6}$")
    new_password: str = Field(min_length=8, max_length=72)
    password_confirm: str

    @model_validator(mode="after")
    def passwords_match(self) -> "PasswordResetRequest":
        if self.new_password != self.password_confirm:
            raise ValueError("Passwords do not match")
        return self


class ChangePasswordRequest(BaseModel):
    password: str = Field(..., min_length=8)
    password_confirm: str