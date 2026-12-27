"""SQLite-backed translation cache. Persistent across proxy restarts."""
from __future__ import annotations

import asyncio
import hashlib
from pathlib import Path

import aiosqlite

# 缓存命名空间版本：区分繁简切换、语言方向与系统规则英文改写版本，避免旧缓存串用。
_CACHE_STYLE_VERSION = "zh-Hans-v3"
_ASSISTANT_REVERSE_VERSION = "asst-rev-v1"


def content_hash(text: str, *, source: str = "", target: str = "") -> str:
    if source or target:
        material = f"{_CACHE_STYLE_VERSION}:{source}->{target}:{text}"
    else:
        material = text
    return hashlib.sha256(material.encode("utf-8")).hexdigest()


def assistant_reverse_hash(text_zh: str) -> str:
    """为内联简体中文回复计算稳定哈希，用于下轮无损还原原始英文以保住 Prompt Caching。"""
    material = f"{_ASSISTANT_REVERSE_VERSION}:{text_zh}"
    return hashlib.sha256(material.encode("utf-8")).hexdigest()


_SCHEMA = """
CREATE TABLE IF NOT EXISTS translations (
    content_hash  TEXT PRIMARY KEY,
    translation   TEXT NOT NULL,
    source_lang   TEXT NOT NULL,
    target_lang   TEXT NOT NULL,
    created_at    TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE TABLE IF NOT EXISTS assistant_reverse (
    zh_hash       TEXT PRIMARY KEY,
    original_en   TEXT NOT NULL,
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

    async def get_assistant_reverse(self, text_zh: str) -> str | None:
        """按译文精确匹配还原原始英文；若客户端裁剪了首尾空白则兼容按 strip 后匹配。"""
        if not text_zh:
            return None
        cur = await self._conn.execute(
            "SELECT original_en FROM assistant_reverse WHERE zh_hash = ?",
            (assistant_reverse_hash(text_zh),),
        )
        row = await cur.fetchone()
        await cur.close()
        if row:
            return row[0]
        stripped = text_zh.strip()
        if stripped and stripped != text_zh:
            cur = await self._conn.execute(
                "SELECT original_en FROM assistant_reverse WHERE zh_hash = ?",
                (assistant_reverse_hash(stripped),),
            )
            row = await cur.fetchone()
            await cur.close()
            if row:
                start = text_zh.index(stripped)
                lead = text_zh[:start]
                trail = text_zh[start + len(stripped):]
                return f"{lead}{row[0]}{trail}"
        return None

    async def set_assistant_reverse(self, text_zh: str, original_en: str) -> None:
        if not text_zh or not original_en:
            return
        async with self._write_lock:
            await self._conn.execute(
                "INSERT OR REPLACE INTO assistant_reverse (zh_hash, original_en) VALUES (?, ?)",
                (assistant_reverse_hash(text_zh), original_en),
            )
            stripped_zh = text_zh.strip()
            stripped_en = original_en.strip()
            if stripped_zh and stripped_zh != text_zh and stripped_en:
                await self._conn.execute(
                    "INSERT OR IGNORE INTO assistant_reverse (zh_hash, original_en) VALUES (?, ?)",
                    (assistant_reverse_hash(stripped_zh), stripped_en),
                )
            await self._conn.commit()

    async def close(self) -> None:
        await self._conn.close()
