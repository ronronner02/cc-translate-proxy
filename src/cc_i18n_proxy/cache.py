"""SQLite-backed translation cache. Persistent across proxy restarts."""
from __future__ import annotations

import asyncio
import hashlib
from pathlib import Path

import aiosqlite

# 缓存命名空间版本：区分繁简切换、语言方向与系统规则英文改写版本，避免旧缓存串用。
_CACHE_STYLE_VERSION = "zh-Hans-v3"


def content_hash(text: str, *, source: str = "", target: str = "") -> str:
    if source or target:
        material = f"{_CACHE_STYLE_VERSION}:{source}->{target}:{text}"
    else:
        material = text
    return hashlib.sha256(material.encode("utf-8")).hexdigest()


_SCHEMA = """
CREATE TABLE IF NOT EXISTS translations (
    content_hash  TEXT PRIMARY KEY,
    translation   TEXT NOT NULL,
    source_lang   TEXT NOT NULL,
    target_lang   TEXT NOT NULL,
    created_at    TEXT NOT NULL DEFAULT (datetime('now'))
);
"""


class TranslationCache:
    def __init__(self, conn: aiosqlite.Connection):
        self._conn = conn
        self._write_lock = asyncio.Lock()

    @classmethod
    async def create(cls, path: Path) -> "TranslationCache":
        path.parent.mkdir(parents=True, exist_ok=True)
        conn = await aiosqlite.connect(path)
        await conn.execute("PRAGMA journal_mode=WAL")
        await conn.execute("PRAGMA synchronous=NORMAL")
        await conn.execute("PRAGMA busy_timeout=5000")
        await conn.executescript(_SCHEMA)
        await conn.commit()
        return cls(conn)

    async def get(self, content_hash: str) -> str | None:
        cur = await self._conn.execute(
            "SELECT translation FROM translations WHERE content_hash = ?",
            (content_hash,),
        )
        row = await cur.fetchone()
        await cur.close()
        return row[0] if row else None

    async def set(self, content_hash: str, translation: str, *, source: str, target: str) -> None:
        async with self._write_lock:
            await self._conn.execute(
                "INSERT OR REPLACE INTO translations (content_hash, translation, source_lang, target_lang) VALUES (?, ?, ?, ?)",
                (content_hash, translation, source, target),
            )
            await self._conn.commit()

    async def close(self) -> None:
        await self._conn.close()
