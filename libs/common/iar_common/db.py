"""Async PostgreSQL access (psycopg 3 connection pool)."""

from __future__ import annotations

import asyncio
from typing import Any

from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from .logging import get_logger

log = get_logger(__name__)

__all__ = ["Database", "Jsonb", "vector_literal"]


def vector_literal(vec: list[float]) -> str:
    """pgvector text literal, used with an explicit ::vector cast."""
    return "[" + ",".join(f"{x:.6f}" for x in vec) + "]"


class Database:
    def __init__(self, dsn: str, min_size: int = 1, max_size: int = 10):
        self._dsn = dsn
        self._pool = AsyncConnectionPool(
            dsn, min_size=min_size, max_size=max_size, open=False, kwargs={"row_factory": dict_row, "autocommit": True}
        )

    async def connect(self, attempts: int = 60, delay: float = 2.0) -> None:
        for i in range(1, attempts + 1):
            try:
                await self._pool.open(wait=True, timeout=10)
                async with self._pool.connection() as conn:
                    await conn.execute("SELECT 1")
                log.info("db.connected")
                return
            except Exception as exc:  # noqa: BLE001
                log.warning("db.connect_retry", attempt=i, error=str(exc))
                await asyncio.sleep(delay)
        raise RuntimeError("could not connect to PostgreSQL")

    async def close(self) -> None:
        await self._pool.close()

    async def ping(self) -> bool:
        try:
            async with self._pool.connection() as conn:
                await conn.execute("SELECT 1")
            return True
        except Exception:  # noqa: BLE001
            return False

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        async with self._pool.connection() as conn:
            cur = await conn.execute(sql, args or None)
            return await cur.fetchall() if cur.description else []

    async def fetchrow(self, sql: str, *args: Any) -> dict[str, Any] | None:
        rows = await self.fetch(sql, *args)
        return rows[0] if rows else None

    async def fetchval(self, sql: str, *args: Any) -> Any:
        row = await self.fetchrow(sql, *args)
        return next(iter(row.values())) if row else None

    async def execute(self, sql: str, *args: Any) -> int:
        async with self._pool.connection() as conn:
            cur = await conn.execute(sql, args or None)
            return cur.rowcount
