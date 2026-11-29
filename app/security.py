import secrets

from fastapi import Depends, HTTPException, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from app.config import get_settings

bearer = HTTPBearer(auto_error=False)


def _check_token(
    credentials: HTTPAuthorizationCredentials | None,
    expected: str | None,
    actor: str,
) -> str:
    if credentials is None:
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Bearer token required")
    if expected is None:
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "This API role is not configured")
    if not secrets.compare_digest(credentials.credentials, expected):
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Invalid bearer token")
    return actor


async def require_requester(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer),
) -> str:
    settings = get_settings()
    token = settings.api_bearer_token.get_secret_value() if settings.api_bearer_token else None
    return _check_token(credentials, token, settings.api_token_actor)


async def require_reviewer(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer),
) -> str:
    settings = get_settings()
    token = settings.approval_bearer_token.get_secret_value() if settings.approval_bearer_token else None
    return _check_token(credentials, token, settings.approval_token_actor)
