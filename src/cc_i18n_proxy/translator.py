"""Translator adapter abstraction: GeminiNativeAdapter & OpenAICompatAdapter."""
from __future__ import annotations

import json as _json
import logging as _logging
import re
from dataclasses import dataclass, field
from datetime import datetime as _datetime, timezone as _timezone
from typing import Any, Callable, Protocol

import httpx as _httpx
from google import genai
from google.genai import types as _genai_types

_log = _logging.getLogger(__name__)


# Explicit escapes — plan literal `豈` rendered as U+8C48 (regular CJK), not
# U+F900 (CJK Compat start), which silently included Hangul (U+AC00-D7AF).
_CJK_RE = re.compile(
    r"[\u4e00-\u9fff"   # CJK Unified Ideographs (BMP)
    r"\u3400-\u4dbf"    # CJK Extension A
    r"\uf900-\ufaff]"   # CJK Compatibility Ideographs
)


def has_cjk(text: str) -> bool:
    return bool(_CJK_RE.search(text))


@dataclass(frozen=True)
class TranslationResult:
    text: str
    source_lang: str
    target_lang: str


# === Error class hierarchy ===

class RateLimitError(Exception):
    """HTTP 429 — retryable; chain advances to next adapter."""


class ServerError(Exception):
    """HTTP 5xx — retryable."""


class NetworkError(Exception):
    """Timeout, DNS failure, ConnectionError — retryable."""


class AuthError(Exception):
    """HTTP 401 — fatal by conservative design (spec §4.4.1).

    A 401 from one adapter does not necessarily mean other adapters' keys
    are also bad, but trying them blindly would burn requests against
    every provider in the chain. Surfaced as TranslatorConfigError so
    the user sees the actual problem in audit + UI.
    """


class ClientError(Exception):
    """HTTP 400 / 404 / 422 / other 4xx — fatal; request shape error."""


class TranslatorChainExhausted(Exception):
    """All retryable adapters in the chain failed; pipeline maps to translate_api_outage."""

    def __init__(self, errors: list[dict[str, Any]]):
        self.errors = errors
        super().__init__(f"all chain adapters exhausted; {len(errors)} retryable errors")


class TranslatorConfigError(Exception):
    """Fatal error from an adapter (auth/client); chain stops short of trying next.

    Pipeline maps to translator_config_error.
    """

    def __init__(self, *, provider: str, cause: Exception,
                 failover_attempts: list[str] | None = None,
                 failover_errors: list[dict[str, Any]] | None = None):
        self.provider = provider
        self.cause = cause
        self.failover_attempts = list(failover_attempts) if failover_attempts is not None else []
        self.failover_errors = list(failover_errors) if failover_errors is not None else []
        super().__init__(f"config error from {provider}: {cause}")


# === Annotated result wrapper ===

@dataclass(frozen=True)
class AnnotatedResult:
    """Wraps a TranslationResult with provenance for audit logging."""

    result: TranslationResult
    provider_name: str
    failover_attempts: list[str] = field(default_factory=list)
    failover_errors: list[dict[str, Any]] = field(default_factory=list)


class Translator(Protocol):
    async def translate(self, text: str, *, source: str, target: str) -> TranslationResult: ...


_LANG_NAMES = {
    "zh": "Simplified Chinese",
    "zh-Hans": "Simplified Chinese",
    "zh-CN": "Simplified Chinese",
    "zh-Hant": "Traditional Chinese",
    "en": "English",
    "en-system": "English",
    "ja": "Japanese",
}

_SYSTEM_RULES = """You translate developer/LLM content for a Simplified Chinese (Mainland China) developer reader who reads English fluently.

Language & terminology rules:
- Always output standard Simplified Chinese (简体中文) using idiomatic Mainland China developer terminology (e.g. 信息, 内存, 缓存, 线程, 进程, 文件, 默认, 配置, 调用, 接口, 仓库, 分支, 数组, 对象), NEVER Traditional Chinese characters or Taiwan-specific terms.
- Style ("anti-tofu-spangenese"):
  - KEEP English when the term is a technical proper noun with no natural Chinese rendering: API, hook, commit, token, prompt, system prompt, session, cron, RAG, JWT, embedding, framework / library / tool / protocol names (FastAPI, React, gRPC, Docker, Nginx, etc.).
  - TRANSLATE when the word is a verb, adjective, or abstract concept with a natural Chinese rendering (e.g. "spark joy" → 触动, "core" → 核心, "explore" → 探索).
  - Decision rule: ask "could this English word translate naturally? would translating make it more readable?". If yes, translate.
  - Cap: at most 2-3 English jargon per sentence; 3+ "translatable but kept" English words = over-stuffed, translate more.

Output rules:
- Preserve code blocks, inline code (`...`), file paths, markdown link targets (`[label](exact/path)`), CLI commands, URLs, and markdown formatting verbatim — NEVER alter or misspell a single character inside filenames, paths, URLs, or code.
- Output ONLY the translation. No preamble, no explanation, no quotes, no trailing labels like "Translation:".
- If the input is already in the target language, return it unchanged."""

_SYSTEM_RULES_TO_EN = """You translate developer/LLM user prompts into clear, natural, idiomatic English for an upstream English LLM.

Translation rules:
- Translate ALL non-English (especially Chinese) natural-language prose into clear English, including prose inside wrapper tags such as `<command-args>...</command-args>` or after labels like `User request:`.
- Preserve wrapper tag names (e.g. `<command-message>`, `<command-name>`, `<command-args>`), code blocks, inline code (`...`), file paths, CLI commands, URLs, identifiers, and markdown formatting verbatim.
- Keep technical terminology accurate and concise.
- Output ONLY the translation. No preamble, no explanation, no quotes, and no trailing labels like "Translation:".
- If the input is already pure English (no non-English prose), return it unchanged."""

_SYSTEM_RULES_SYSTEM_TO_EN = """You translate system prompts and instruction reminders (such as CLAUDE.md, AGENTS.md, or `<system-reminder>` excerpts) into clear, concise English for an English-only upstream LLM channel.

Rules:
- Translate ALL non-English (especially Chinese) prose into natural English so that NO Chinese characters remain in the output.
- Preserve markdown headings, lists, code blocks, inline code (`...`), file paths, CLI commands, URLs, config keys, XML/HTML tags, and identifiers verbatim.
- CRITICAL LANGUAGE-RULE ADAPTATION: This session runs behind a bidirectional translation proxy that automatically translates the assistant's English output back into Simplified Chinese for the user. Therefore, if the input contains any language rule requiring the assistant's responses or user-facing natural-language output to be written in Chinese (e.g. Simplified Chinese, Traditional Chinese, 中文), rewrite that language rule to require **clear, natural English** instead. Keep all other non-language rules (coding guidelines, commit attribution rules, workflow rules, tool rules) faithfully intact.
- Output ONLY the translated text. No preamble, no explanation, no surrounding quotes."""


def _select_system_rules(target: str) -> str:
    """按翻译目标方向选择系统提示词，避免中译英方向被简中输出规则干扰。"""
    t = (target or "").strip().lower()
    if t == "en-system":
        return _SYSTEM_RULES_SYSTEM_TO_EN
    if t == "en" or t.startswith("en-"):
        return _SYSTEM_RULES_TO_EN
    return _SYSTEM_RULES

_USER_TEMPLATE = """Translate from {source_name} to {target_name}.

Input:
{text}

Output:"""


def _concat_for_legacy_role(system: str, user: str) -> str:
    """Fallback for adapters whose API can't take a system role separately.

    Concatenates with double newline so the LLM still distinguishes rules
    from payload. Use this when the provider SDK has no system_instruction /
    system role / equivalent. Behaviour matches the pre-Tier(g) single-prompt
    mode — correctness preserved, but loses prompt-prefix caching benefit.
    """
    return f"{system}\n\n{user}"


_SYS_INSTRUCTION_REJECT_RE = re.compile(
    r"system[\s_]?instruction|developer[\s_]?instruction", re.IGNORECASE
)


def _is_system_instruction_rejection(exc: Exception) -> bool:
    """True if exc is a 400 rejecting system_instruction (older Gemma models)."""
    code = getattr(exc, "code", None)
    message = getattr(exc, "message", None) or str(exc)
    return code == 400 and bool(_SYS_INSTRUCTION_REJECT_RE.search(message))


class GeminiNativeAdapter:
    """Translator adapter backed by the google-genai SDK."""

    def __init__(self, api_key: str, model: str = "gemini-2.5-flash"):
        if not api_key:
            raise ValueError("GEMINI_API_KEY required for GeminiNativeAdapter")
        self._client = genai.Client(api_key=api_key)
        self._model_name = model
        self._uses_system_instruction: bool | None = None

    async def translate(self, text: str, *, source: str, target: str) -> TranslationResult:
        user_prompt = _USER_TEMPLATE.format(
            text=text,
            source_name=_LANG_NAMES.get(source, source),
            target_name=_LANG_NAMES.get(target, target),
        )
        system_rules = _select_system_rules(target)
        resp = await self._generate_with_fallback(user_prompt, system_rules=system_rules)
        translated = (resp.text or "").strip()
        if not translated:
            raise RuntimeError("translator returned empty response")
        return TranslationResult(text=translated, source_lang=source, target_lang=target)

    async def _generate_with_fallback(self, user_prompt: str, *, system_rules: str = _SYSTEM_RULES):
        if self._uses_system_instruction is True:
            return await self._generate_async(
                user_prompt, use_system_instruction=True, system_rules=system_rules,
            )
        if self._uses_system_instruction is False:
            return await self._generate_async(
                _concat_for_legacy_role(system_rules, user_prompt),
                use_system_instruction=False,
                system_rules=system_rules,
            )
        try:
            resp = await self._generate_async(
                user_prompt, use_system_instruction=True, system_rules=system_rules,
            )
        except Exception as exc:  # noqa: BLE001 — narrow check below; re-raise otherwise
            if not _is_system_instruction_rejection(exc):
                raise
            _log.warning(
                "model %s rejected system_instruction (%s); "
                "falling back to concatenated prompt",
                self._model_name, exc,
            )
            self._uses_system_instruction = False
            return await self._generate_async(
                _concat_for_legacy_role(system_rules, user_prompt),
                use_system_instruction=False,
                system_rules=system_rules,
            )
        self._uses_system_instruction = True
        return resp

    async def _generate_async(
        self, prompt: str, *, use_system_instruction: bool, system_rules: str = _SYSTEM_RULES,
    ):
        config = (
            _genai_types.GenerateContentConfig(system_instruction=system_rules)
            if use_system_instruction else None
        )
        return await self._client.aio.models.generate_content(
            model=self._model_name, contents=prompt, config=config,
        )


class OpenAICompatAdapter:
    """Translator adapter for any OpenAI-compatible /v1/chat/completions endpoint.

    Reuses a persistent httpx.AsyncClient connection pool (lazily initialized on
    first request so HTTP mocks installed after __init__ still intercept calls).
    """

    def __init__(
        self,
        *,
        base_url: str,
        api_key: str,
        model: str,
        timeout: float = 20.0,
        reasoning_effort: str = "",
    ):
        self._base_url = base_url.rstrip("/")
        self._api_key = api_key
        self._model = model
        self._timeout = timeout
        self._reasoning_effort = reasoning_effort
        self._client: _httpx.AsyncClient | None = None

    def _get_client(self) -> _httpx.AsyncClient:
        if self._client is None or self._client.is_closed:
            self._client = _httpx.AsyncClient(
                base_url=self._base_url,
                timeout=self._timeout,
                limits=_httpx.Limits(max_connections=32, max_keepalive_connections=16),
            )
        return self._client

    async def aclose(self) -> None:
        if self._client is not None and not self._client.is_closed:
            await self._client.aclose()
        self._client = None

    async def translate(self, text: str, *, source: str, target: str) -> TranslationResult:
        user_prompt = _USER_TEMPLATE.format(
            text=text,
            source_name=_LANG_NAMES.get(source, source),
            target_name=_LANG_NAMES.get(target, target),
        )
        system_rules = _select_system_rules(target)
        headers = {"Content-Type": "application/json"}
        if self._api_key:
            headers["Authorization"] = f"Bearer {self._api_key}"
        payload: dict[str, Any] = {
            "model": self._model,
            "messages": [
                {"role": "system", "content": system_rules},
                {"role": "user", "content": user_prompt},
            ],
            "temperature": 0.0,
        }
        if self._reasoning_effort:
            payload["reasoning_effort"] = self._reasoning_effort

        client = self._get_client()
        try:
            resp = await client.post("/chat/completions", json=payload, headers=headers)
        except _httpx.TimeoutException as exc:
            raise NetworkError(f"timeout: {exc}") from exc
        except _httpx.ConnectError as exc:
            raise NetworkError(f"connect: {exc}") from exc
        except _httpx.RequestError as exc:
            raise NetworkError(f"request: {exc}") from exc

        # Map HTTP status → error class
        if resp.status_code == 429:
            retry_after = resp.headers.get("retry-after", "")
            raise RateLimitError(f"rate limited (retry-after={retry_after})")
        if 500 <= resp.status_code < 600:
            raise ServerError(f"upstream {resp.status_code}: {resp.text[:200]}")
        if resp.status_code == 401:
            raise AuthError("unauthorized (401)")
        if 400 <= resp.status_code < 500:
            # 聚合中转站将上游模型暂时异常包装为 4xx + upstream_error 时，按可重试服务端异常触发 failover。
            if '"upstream_error"' in resp.text:
                raise ServerError(f"upstream {resp.status_code}: {resp.text[:200]}")
            raise ClientError(f"{resp.status_code}: {resp.text[:200]}")

        try:
            body = resp.json()
            raw_content = body["choices"][0]["message"].get("content")
            translated = raw_content if isinstance(raw_content, str) else ""
        except (KeyError, IndexError, AttributeError, _json.JSONDecodeError) as exc:
            raise RuntimeError(f"malformed response: {exc}; body={resp.text[:200]}") from exc

        # Strip reasoning-model thinking blocks (qwen3, deepseek-r1, etc.).
        translated = re.sub(r"<think>.*?</think>\s*", "", translated, flags=re.DOTALL).strip()

        if not translated:
            raise RuntimeError("translator returned empty response")

        return TranslationResult(text=translated, source_lang=source, target_lang=target)


@dataclass(frozen=True)
class NamedAdapter:
    """A Translator adapter paired with a stable name used in chain references and audit."""

    name: str
    adapter: Translator


def _error_to_dict(provider_name: str, exc: Exception) -> dict:
    """Serialize an adapter error for audit/UI display."""
    payload = {
        "provider": provider_name,
        "code": _classify_code(exc),
        "message": str(exc)[:500],
        "timestamp": _datetime.now(_timezone.utc).isoformat(),
    }
    msg = str(exc)
    if "retry-after=" in msg:
        retry_value = msg.split("retry-after=")[-1].removesuffix(")").strip()
        if retry_value:
            payload["retry_after"] = retry_value
    return payload


def _classify_code(exc: Exception) -> int | str:
    if isinstance(exc, RateLimitError):
        return 429
    if isinstance(exc, AuthError):
        return 401
    if isinstance(exc, ClientError):
        msg = str(exc)
        if msg[:3].isdigit():
            return int(msg[:3])
        return "4xx"
    if isinstance(exc, ServerError):
        msg = str(exc)
        if "upstream " in msg:
            try:
                return int(msg.split("upstream ")[1].split(":")[0])
            except (IndexError, ValueError):
                return "5xx"
        return "5xx"
    if isinstance(exc, NetworkError):
        return "network"
    return "unknown"


def _normalize_chain_error(exc: Exception) -> Exception:
    """将 Gemini SDK / httpx 等底层异常归类到标准错误层次，确保链路可正确 failover。"""
    if isinstance(exc, (RateLimitError, ServerError, NetworkError, AuthError, ClientError)):
        return exc
    if isinstance(exc, _httpx.RequestError):
        return NetworkError(str(exc))
    if isinstance(exc, RuntimeError):
        return ServerError(str(exc))
    code = getattr(exc, "code", None)
    if isinstance(code, int):
        msg = getattr(exc, "message", None) or str(exc)
        if code == 429:
            return RateLimitError(f"rate limited (429): {msg[:200]}")
        if 500 <= code < 600:
            return ServerError(f"upstream {code}: {msg[:200]}")
        if code in (401, 403):
            return AuthError(f"unauthorized ({code})")
        if 400 <= code < 500:
            return ClientError(f"{code}: {msg[:200]}")
    return exc


class TranslatorChain:
    """Chain of NamedAdapter, with reactive failover on retryable errors and
    fatal short-circuit on auth/client errors. Active head comes from a callable
    so state.json polling can be wired separately."""

    def __init__(self, *,
                 default_chain: list[NamedAdapter],
                 enabled_by_name: dict[str, NamedAdapter],
                 active_head_reader: Callable[[], str | None]):
        if not default_chain:
            raise ValueError("default_chain must not be empty")
        self._default_chain = default_chain
        self._enabled_by_name = enabled_by_name
        self._read_head = active_head_reader

    def default_chain_names(self) -> list[str]:
        return [a.name for a in self._default_chain]

    def enabled_adapters(self) -> dict[str, NamedAdapter]:
        return dict(self._enabled_by_name)

    async def aclose(self) -> None:
        seen: set[int] = set()
        for named in list(self._default_chain) + list(self._enabled_by_name.values()):
            adapter = named.adapter
            if id(adapter) in seen:
                continue
            seen.add(id(adapter))
            closer = getattr(adapter, "aclose", None)
            if callable(closer):
                await closer()

    async def translate(self, text: str, *, source: str, target: str) -> AnnotatedResult:
        head_name = self._read_head()
        ordered = self._chain_starting_from(head_name)
        return await self._run_ordered(text, source=source, target=target, ordered=ordered)

    async def translate_with_head(
        self, text: str, *, source: str, target: str, head_name: str,
    ) -> AnnotatedResult:
        if head_name not in self._enabled_by_name:
            raise ValueError(f"head_name {head_name!r} not in enabled providers")
        head = self._enabled_by_name[head_name]
        rest = [a for a in self._default_chain if a.name != head_name]
        ordered = [head] + rest
        return await self._run_ordered(text, source=source, target=target, ordered=ordered)

    async def _run_ordered(
        self, text: str, *, source: str, target: str, ordered: list[NamedAdapter],
    ) -> AnnotatedResult:
        attempts: list[str] = []
        errors: list[dict[str, Any]] = []
        for named in ordered:
            try:
                result = await named.adapter.translate(text, source=source, target=target)
                return AnnotatedResult(
                    result=result, provider_name=named.name,
                    failover_attempts=list(attempts), failover_errors=list(errors),
                )
            except Exception as raw_exc:  # noqa: BLE001
                exc = _normalize_chain_error(raw_exc)
                if isinstance(exc, (RateLimitError, ServerError, NetworkError)):
                    attempts.append(named.name)
                    errors.append(_error_to_dict(named.name, exc))
                    continue
                if isinstance(exc, (AuthError, ClientError)):
                    _log.error("translator_config_error from %s: %s", named.name, exc)
                    raise TranslatorConfigError(
                        provider=named.name, cause=exc,
                        failover_attempts=list(attempts),
                        failover_errors=list(errors) + [_error_to_dict(named.name, exc)],
                    ) from exc
                raise
        raise TranslatorChainExhausted(errors)

    def _chain_starting_from(self, head_name: str | None) -> list[NamedAdapter]:
        if head_name is None or head_name not in self._enabled_by_name:
            if head_name is not None:
                _log.warning("active_head %r not in enabled providers; using default_chain", head_name)
            return list(self._default_chain)
        head = self._enabled_by_name[head_name]
        rest = [a for a in self._default_chain if a.name != head_name]
        return [head] + rest
