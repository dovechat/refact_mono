import secrets

from fastapi import HTTPException, Security, status
from fastapi.security import APIKeyHeader

from core.config import settings


internal_token_scheme = APIKeyHeader(name="X-Internal-Token", auto_error=False)


async def require_internal_token(token: str | None = Security(internal_token_scheme)) -> None:
    """Авторизация межсервисных вызовов chat <-> crm (заголовок X-Internal-Token)."""
    expected = settings.internal_api_token
    if not expected:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="INTERNAL_API_TOKEN is not configured",
        )
    if not token or not secrets.compare_digest(token, expected):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid internal token"
        )


'''
def check_conversation_access(
        conversation_id: uuid.UUID,
        current_user: UserContext = Depends(get_current_user),
        chat_service: ChatService = Depends(get_chat_service)
):
    """Verify user has access to conversation"""

    async def access_checker():
        conversation = await chat_service.get_conversation(
            conversation_id=conversation_id,
            tenant_id=current_user.tenant_id
        )
        if not conversation:
            from fastapi import HTTPException
            raise HTTPException(status_code=404, detail="Conversation not found")
        return conversation_id

    return access_checker
'''