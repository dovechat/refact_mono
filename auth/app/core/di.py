"""Auth service DI container provider."""

from collections.abc import AsyncIterator
from dishka import Provider, Scope, make_async_container, provide
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.uow import AuthUnitOfWork
from app.services.auth_service import AuthService
from app.services.jwt_services import JWTService
from app.services.user_service import UserService
from core.database import AsyncSessionLocal
from repo.user import UserRepository


class AuthProvider(Provider):
    scope = Scope.REQUEST

    jwt_service = provide(JWTService, scope=Scope.APP)
    user_repo = provide(UserRepository)
    auth_service = provide(AuthService)
    user_service = provide(UserService)
    uow = provide(AuthUnitOfWork)

    @provide
    async def provide_session(self) -> AsyncIterator[AsyncSession]:
        session = AsyncSessionLocal()
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise
        finally:
            await session.close()


container = make_async_container(AuthProvider())
