from collections.abc import AsyncIterator
from pathlib import Path

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase
from sqlalchemy.pool import NullPool

from app.config import get_settings


class Base(DeclarativeBase):
    pass


settings = get_settings()
if settings.database_url.startswith("sqlite+"):
    Path("./var").mkdir(parents=True, exist_ok=True)

connect_args = {"timeout": 30} if settings.database_url.startswith("sqlite+") else {}
engine_options = {"connect_args": connect_args}
if (
    settings.app_env == "production"
    and settings.process_role == "api"
    and not settings.database_url.startswith("sqlite+")
):
    # Vercel function instances scale independently; let the managed database pool connections.
    engine_options["poolclass"] = NullPool
else:
    engine_options["pool_pre_ping"] = True
engine = create_async_engine(settings.database_url, **engine_options)
SessionFactory = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)


async def get_session() -> AsyncIterator[AsyncSession]:
    async with SessionFactory() as session:
        yield session
