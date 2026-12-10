"""Зависимости сервиса auth."""

from fastapi import Depends

from app.services.auth_service import AuthService
from app.services.jwt_services import JWTService
from app.services.user_service import UserService
from core.dependencies import get_user_repository
from repo.user import UserRepository


def get_jwt_service() -> JWTService:
    """Get JWT service instance."""
    return JWTService()


def get_auth_service(jwt_service: JWTService = Depends(get_jwt_service)) -> AuthService:
    """Get auth service instance."""
    return AuthService(jwt_service=jwt_service)


def get_user_service(
    user_repo: UserRepository = Depends(get_user_repository),
) -> UserService:
    """Get user service instance."""
    return UserService(user_repo)