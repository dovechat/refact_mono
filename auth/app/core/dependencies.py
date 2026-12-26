"""Зависимости сервиса auth."""

from fastapi import Depends
from dishka.integrations.fastapi import FromDishka, inject

from app.services.auth_service import AuthService
from app.services.jwt_services import JWTService
from app.services.user_service import UserService
from repo.user import UserRepository
