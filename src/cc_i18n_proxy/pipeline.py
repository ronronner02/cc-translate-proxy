"""In-process translation pipeline. Coordinates schema parser + cache + translator chain."""
from __future__ import annotations

import asyncio
import logging
import re
from dataclasses import dataclass, field
from typing import Any

from cc_i18n_proxy.cache import TranslationCache, content_hash
from cc_i18n_proxy.schema_parser import (
    BlockKind,
    classify_user_content,
    rebuild_user_content,
)
from cc_i18n_proxy.translator import (
    AnnotatedResult,
    Translator,
    TranslatorChainExhausted,
    TranslatorConfigError,
    _error_to_dict,
    has_cjk,
)

log = logging.getLogger(__name__)

# 限制单请求内并发翻译协程数，防止长历史冷启动时瞬间打爆上游限流。
_MAX_CONCURRENT_TRANSLATIONS = 5

_COMMAND_ARGS_RE = re.compile(r"(<command-args>)(.*?)(</command-args>)", re.DOTALL)
_USER_REQUEST_RE = re.compile(r"^(.*?User request:[ \t]*)(.+)$", re.DOTALL)
_SYSTEM_REMINDER_RE = re.compile(
    r"^(\s*<system-reminder>\s*)(.*?)(\s*</system-reminder>\s*)$",
    re.DOTALL,
)


@dataclass(frozen=True)
class PipelineResult:
    """Per-request translation outcome.

    UI consumers MUST read `user_status` for health signals. `sources["user"]`
    reports the dominant source-of-translation (cache / translator_api /
    fallback_passthrough) and is silent for no-CJK input — it is not a status field.
    """

    body: dict[str, Any]
    sources: dict[str, str]
    user_provider: str = ""
    user_failover_attempts: list[str] = field(default_factory=list)
    user_failover_errors: list[dict[str, Any]] = field(default_factory=list)
    user_status: str = "ok"


def _split_segments_preserving_fences(text: str) -> list[str]:
    """按空行切分段落（跳过围栏代码块内部空行），拼接后与原文完全一致。"""
    lines = text.splitlines(keepends=True)
    segments: list[str] = []
    buf: list[str] = []
    in_fence = False
    for line in lines:
        stripped = line.strip()
        if stripped.startswith("```"):
            in_fence = not in_fence
            buf.append(line)
            continue
        if not in_fence and stripped == "":
            if buf:
                segments.append("".join(buf))
                buf = []
            segments.append(line)
        else:
            buf.append(line)
    if buf:
        segments.append("".join(buf))
    return segments


def _split_trim_ws(text: str) -> tuple[str, str, str]:
    """拆出前导空白、核心正文与尾随空白，便于译文按原空白格式回填。"""
    stripped = text.strip()
    if not stripped:
        return text, "", ""
    start = text.index(stripped)
    end = start + len(stripped)
    return text[:start], stripped, text[end:]


def _plan_user_text_parts(text: str) -> list[tuple[str, str, str, bool]]:
    """把普通 user 文本拆成 [(lead_ws, core, trail_ws, should_translate), ...]。

    针对 Claude Code 的 `<command-args>` 包装块与 `/intl` 技能展开块，仅抽取真正含中文的
    用户请求段落翻译，既避免 XML 标签干扰翻译模型，又让两处相同提问共享缓存。
    """
    if "<command-args>" in text:
        outside = _COMMAND_ARGS_RE.sub("", text)
        if not has_cjk(outside):
            parts: list[tuple[str, str, str, bool]] = []
            pos = 0
            for m in _COMMAND_ARGS_RE.finditer(text):
                if m.start() > pos:
                    parts.append(("", text[pos:m.start()], "", False))
                parts.append(("", m.group(1), "", False))
                inner = m.group(2)
                if has_cjk(inner):
                    lead, core, trail = _split_trim_ws(inner)
                    parts.append((lead, core, trail, bool(core)))
                else:
                    parts.append(("", inner, "", False))
                parts.append(("", m.group(3), "", False))
                pos = m.end()
            if pos < len(text):
                parts.append(("", text[pos:], "", False))
            return parts

    if "PROXY_STATE:" in text:
        m = _USER_REQUEST_RE.match(text)
        if m and not has_cjk(m.group(1)) and has_cjk(m.group(2)):
            lead, core, trail = _split_trim_ws(m.group(2))
            return [
                ("", m.group(1), "", False),
                (lead, core, trail, bool(core)),
            ]

    return [("", text, "", True)]


def _plan_system_text_parts(text: str) -> list[tuple[str, str, str, bool]]:
    """把系统提示词或 `<system-reminder>` 拆成保留英文原样、仅翻译含中文段落的片段。"""
    prefix = ""
    suffix = ""
    inner = text
    m = _SYSTEM_REMINDER_RE.match(text)
    if m:
        prefix, inner, suffix = m.group(1), m.group(2), m.group(3)
    elif text.startswith("<system-reminder>"):
        prefix = "<system-reminder>"
        inner = text[len("<system-reminder>"):]

    parts: list[tuple[str, str, str, bool]] = []
    if prefix:
        parts.append(("", prefix, "", False))
    for seg in _split_segments_preserving_fences(inner):
        if has_cjk(seg):
            lead, core, trail = _split_trim_ws(seg)
            parts.append((lead, core, trail, bool(core)))
        else:
            parts.append(("", seg, "", False))
    if suffix:
        parts.append(("", suffix, "", False))
    return parts


class TranslationPipeline:
    def __init__(self, *, translator: Translator, cache: TranslationCache):
        self._translator = translator
        self._cache = cache

    @property
    def cache(self) -> TranslationCache:
        return self._cache

    async def translate_request_body(
        self,
        body: dict[str, Any],
        *,
        restore_assistant_history: bool = False,
    ) -> PipelineResult:
        new_body = dict(body)
        messages = list(body.get("messages", []))
        sources_seen: set[str] = set()
        user_provider = ""
        user_failover_attempts: list[str] = []
        user_failover_errors: list[dict[str, Any]] = []
        user_status = "ok"
        had_translation_attempt = False
        had_outage = False
        had_config_error = False

        resolved_by_hash: dict[str, str] = {}
        # [(hash, text, target_lang), ...] 保持出现顺序并去重
        pending_unique: list[tuple[str, str, str]] = []
        pending_seen: set[str] = set()

        async def _register_parts(
            parts: list[tuple[str, str, str, bool]],
            *,
            target_lang: str,
        ) -> list[tuple[str, str, str, str | None]]:
            """为需要翻译的片段计算哈希、查缓存并登记待翻译任务。"""
            nonlocal had_translation_attempt
            planned: list[tuple[str, str, str, str | None]] = []
            for lead, core, trail, should_translate in parts:
                if not should_translate or not core or not has_cjk(core):
                    planned.append((lead, core, trail, None))
                    continue

                had_translation_attempt = True
                h = content_hash(core, source="zh", target=target_lang)
                planned.append((lead, core, trail, h))

                if h in resolved_by_hash:
                    sources_seen.add("cache")
                    continue

                cached = await self._cache.get(h)
                if cached is not None:
                    resolved_by_hash[h] = cached
                    sources_seen.add("cache")
                    continue

                if h not in pending_seen:
                    pending_seen.add(h)
                    pending_unique.append((h, core, target_lang))
            return planned

        # 第一步 A：扫描顶层 system 字段中含中文的规则/指令（如中文 CLAUDE.md / AGENTS.md）。
        sys_str_plan: list[tuple[str, str, str, str | None]] | None = None
        sys_list_plans: dict[int, list[tuple[str, str, str, str | None]]] = {}
        raw_system = body.get("system")
        if isinstance(raw_system, str) and has_cjk(raw_system):
            sys_str_plan = await _register_parts(
                _plan_system_text_parts(raw_system), target_lang="en-system",
            )
        elif isinstance(raw_system, list):
            for idx, blk in enumerate(raw_system):
                if isinstance(blk, dict) and blk.get("type") == "text":
                    t = blk.get("text", "")
                    if isinstance(t, str) and has_cjk(t):
                        sys_list_plans[idx] = await _register_parts(
                            _plan_system_text_parts(t), target_lang="en-system",
                        )

        # 第一步 B：扫描全部 user 与 assistant 消息块。
        # - user：正文按中译英翻译，含中文的 `<system-reminder>` 按系统规则转英文。
        # - assistant：仅处理 `type == "text"`（绝对不动 thinking/signature/tool_use），
        #   优先查 assistant_reverse 无损还原当初原文英文以保住 Prompt Caching，未命中时再兜底翻译为英文。
        per_msg_plans: dict[int, dict[int | None, list[tuple[str, str, str, str | None]]]] = {}
        direct_restored: dict[int, dict[int | None, str]] = {}

        for msg_idx, msg in enumerate(messages):
            if not isinstance(msg, dict):
                continue
            role = msg.get("role")
            content = msg.get("content", "")

            if role == "assistant":
                if not restore_assistant_history:
                    continue
                asst_restored: dict[int | None, str] = {}
                asst_plans: dict[int | None, list[tuple[str, str, str, str | None]]] = {}
                if isinstance(content, str):
                    if has_cjk(content):
                        rev = await self._cache.get_assistant_reverse(content)
                        if rev is not None:
                            asst_restored[None] = rev
                            sources_seen.add("cache")
                        else:
                            asst_plans[None] = await _register_parts(
                                [("", content, "", True)], target_lang="en",
                            )
                elif isinstance(content, list):
                    for idx, block in enumerate(content):
                        if not isinstance(block, dict) or block.get("type") != "text":
                            continue
                        t = block.get("text", "")
                        if not isinstance(t, str) or not has_cjk(t):
                            continue
                        rev = await self._cache.get_assistant_reverse(t)
                        if rev is not None:
                            asst_restored[idx] = rev
                            sources_seen.add("cache")
                        else:
                            asst_plans[idx] = await _register_parts(
                                [("", t, "", True)], target_lang="en",
                            )
                if asst_restored:
                    direct_restored[msg_idx] = asst_restored
                if asst_plans:
                    per_msg_plans[msg_idx] = asst_plans
                continue

            if role != "user":
                continue

            classified = classify_user_content(content)
            block_plans: dict[int | None, list[tuple[str, str, str, str | None]]] = {}

            for kind, text, idx in classified:
                if kind is BlockKind.TRANSLATE and text is not None and has_cjk(text):
                    block_plans[idx] = await _register_parts(
                        _plan_user_text_parts(text), target_lang="en",
                    )

            # 单独检测含中文的 `<system-reminder>` 块（例如注入的全局/项目 CLAUDE.md、中文技能描述），
            # 翻译其含中文段落并将强制中文输出规则改写为英文，避免上游泄露中文或被迫回复中文。
            if isinstance(content, list):
                for idx, block in enumerate(content):
                    if not isinstance(block, dict) or block.get("type") != "text":
                        continue
                    t = block.get("text", "")
                    if isinstance(t, str) and t.startswith("<system-reminder>") and has_cjk(t):
                        block_plans[idx] = await _register_parts(
                            _plan_system_text_parts(t), target_lang="en-system",
                        )

            if block_plans:
                per_msg_plans[msg_idx] = block_plans

        # 第二步：对所有未命中缓存的唯一片段并发执行翻译。
        if pending_unique:
            sem = asyncio.Semaphore(_MAX_CONCURRENT_TRANSLATIONS)

            async def _translate_one(h: str, text: str, target_lang: str):
                async with sem:
                    try:
                        res = await self._translator.translate(text, source="zh", target=target_lang)
                        return (h, target_lang, "ok", res)
                    except TranslatorChainExhausted as exc:
                        return (h, target_lang, "exhausted", exc)
                    except TranslatorConfigError as exc:
                        return (h, target_lang, "config_error", exc)
                    except Exception as exc:  # noqa: BLE001
                        return (h, target_lang, "unknown", exc)

            outcomes = await asyncio.gather(
                *(_translate_one(h, text, target_lang) for h, text, target_lang in pending_unique)
            )

            for h, target_lang, kind, payload in outcomes:
                if kind == "ok":
                    if isinstance(payload, AnnotatedResult):
                        translated_text = payload.result.text
                        if not user_provider:
                            user_provider = payload.provider_name
                        for n in payload.failover_attempts:
                            if n not in user_failover_attempts:
                                user_failover_attempts.append(n)
                        user_failover_errors.extend(payload.failover_errors)
                    else:
                        translated_text = payload.text
                    resolved_by_hash[h] = translated_text
                    await self._cache.set(h, translated_text, source="zh", target=target_lang)
                    sources_seen.add("translator_api")
                elif kind == "exhausted":
                    had_outage = True
                    user_failover_errors.extend(payload.errors)
                    log.warning("chain exhausted for user text; passthrough")
                    sources_seen.add("fallback_passthrough")
                elif kind == "config_error":
                    had_config_error = True
                    user_failover_attempts.extend(payload.failover_attempts)
                    user_failover_errors.extend(payload.failover_errors)
                    log.error("translator_config_error for user text from %s; passthrough", payload.provider)
                    sources_seen.add("fallback_passthrough")
                else:
                    had_outage = True
                    user_failover_errors.append(_error_to_dict("unknown", payload))
                    log.error("unexpected translator failure; passthrough: %s", payload)
                    sources_seen.add("fallback_passthrough")

        def _render_plan(plan: list[tuple[str, str, str, str | None]]) -> str:
            out_parts: list[str] = []
            for lead, core, trail, h in plan:
                if h is not None and h in resolved_by_hash:
                    out_parts.append(f"{lead}{resolved_by_hash[h]}{trail}")
                else:
                    out_parts.append(f"{lead}{core}{trail}")
            return "".join(out_parts)

        # 第三步 A：重建顶层 system（仅当包含中文段落时才变更，纯英文保持原引用不变）。
        if sys_str_plan is not None:
            new_body["system"] = _render_plan(sys_str_plan)
        elif sys_list_plans and isinstance(raw_system, list):
            new_system: list[Any] = []
            for idx, blk in enumerate(raw_system):
                plan = sys_list_plans.get(idx)
                if plan is not None and isinstance(blk, dict):
                    new_blk = dict(blk)
                    new_blk["text"] = _render_plan(plan)
                    new_system.append(new_blk)
                else:
                    new_system.append(blk)
            new_body["system"] = new_system

        # 第三步 B：按原顺序重建 messages（合并无损还原与新翻译块）。
        new_messages: list[dict[str, Any]] = []
        for msg_idx, msg in enumerate(messages):
            block_plans = per_msg_plans.get(msg_idx)
            restored_map = direct_restored.get(msg_idx)
            if not block_plans and not restored_map:
                new_messages.append(msg)
                continue
            translated_map: dict[int | None, str] = {}
            if restored_map:
                translated_map.update(restored_map)
            if block_plans:
                for idx, plan in block_plans.items():
                    translated_map[idx] = _render_plan(plan)
            new_msg = dict(msg)
            new_msg["content"] = rebuild_user_content(msg.get("content", ""), translated_map)
            new_messages.append(new_msg)

        new_body["messages"] = new_messages

        if had_config_error:
            user_status = "translator_config_error"
        elif had_outage:
            user_status = "translate_api_outage"
        elif (
            had_translation_attempt
            and "fallback_passthrough" in sources_seen
            and "translator_api" not in sources_seen
            and "cache" not in sources_seen
        ):
            user_status = "fallback_passthrough"

        sources = {"user": _dominant(sources_seen)}
        return PipelineResult(
            body=new_body,
            sources=sources,
            user_provider=user_provider,
            user_failover_attempts=user_failover_attempts,
            user_failover_errors=user_failover_errors,
            user_status=user_status,
        )


def _dominant(seen: set[str]) -> str:
    if "translator_api" in seen:
        return "translator_api"
    if "fallback_passthrough" in seen:
        return "fallback_passthrough"
    if "cache" in seen:
        return "cache"
    return "fallback_passthrough"
