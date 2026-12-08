"""Real PostgreSQL for integration tests, migrated by the service's own Alembic history."""

import os
import subprocess
import sys
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool
from testcontainers.community.postgres import PostgresContainer


def postgres_sessions(service_dir: Path):
    """Yield a session factory; the container lives as long as the generator."""
    with PostgresContainer("postgres:16", driver="asyncpg") as postgres:
        url = postgres.get_connection_url()
        variable = f"{service_dir.name.upper()}_DATABASE_URL"
        os.environ[variable] = url
        subprocess.run(
            [sys.executable, "-m", "alembic", "upgrade", "head"],
            cwd=service_dir, check=True, env={**os.environ, variable: url},
        )
        yield async_sessionmaker(create_async_engine(url, poolclass=NullPool), expire_on_commit=False)


async def truncate(sessions, *tables: str) -> None:
    async with sessions.begin() as session:
        await session.execute(text(f"TRUNCATE {', '.join(tables)} RESTART IDENTITY CASCADE"))
