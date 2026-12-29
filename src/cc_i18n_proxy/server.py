"""FastAPI server with true streaming passthrough and full translation pipeline."""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import os
import re
import sys
import time
import uuid
from collections import OrderedDict
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from pydantic import BaseModel as _BaseModel

from cc_i18n_proxy.audit import AuditLogWriter, TurnEntry
from cc_i18n_proxy.cache import TranslationCache, content_hash
from cc_i18n_proxy.config import Config
from cc_i18n_proxy.emitter import FileEmitter
from cc_i18n_proxy.intl_sentinel import write_last_enable
from cc_i18n_proxy.pipeline import TranslationPipeline, _split_trim_ws
from cc_i18n_proxy.translator import (
    AnnotatedResult,
    Translator,
    TranslatorChainExhausted,
    TranslatorConfigError,
)

_SAFE_SESSION_ID_RE = re.compile(r"^[A-Za-z0-9_\-]{1,128}$")
_MAX_TRACKED_SESSIONS = 1000
_MAX_CAPTURE_BYTES = 32 * 1024 * 1024  # 32 MiB 上限，避免异常超大响应撑爆内存
_MARKER_PREFIX_BYTES = b"[CC_I18N_PROXY:"
_COMPACT_CONTINUATION_BYTES = b"This session is being continued from a previous conversation"
_COMPACT_CONTINUATION_PREFIX = "This session is being continued from a previous conversation"
_COMPACT_INTL_CUES = (
    "translation proxy mode enabled",
    "已启用翻译代理模式",
    "proxy_state: enabled",
    "proxy_state enabled",
    "proxy translates to simplified chinese",
    "cc-translate-proxy",
)
_HAS_LATIN_RE = re.compile(r"[A-Za-z]")
_SSE_KEEPALIVE_INTERVAL = 10.0
_SSE_PING_FRAME = b'event: ping\ndata: {"type":"ping"}\n\n'
_EMIT_SKIP_SOURCES = frozenset({"recap", "hook", "command", "suggestion", "compaction"})


class _RetryReq(_BaseModel):
    session: str
    turn_id: int
    head: str = ""


log = logging.getLogger(__name__)

_background_tasks: set[asyncio.Task] = set()


def _spawn_background(coro) -> None:
    """Run a fire-and-forget coroutine while keeping a strong task reference."""
    task = asyncio.create_task(coro)
    _background_tasks.add(task)
    task.add_done_callback(_background_tasks.discard)


def _new_turn_id() -> int:
    return uuid.uuid4().int % 10_000_000


def _trace(event: dict[str, object]) -> None:
    """Emit one JSON-line per translation event when TRACE_TRANSLATION=1."""
    if os.environ.get("TRACE_TRANSLATION") == "1":
        try:
            print("[trace]", json.dumps(event, ensure_ascii=False), file=sys.stderr, flush=True)
        except (TypeError, ValueError):
            print("[trace] (unencodable event)", file=sys.stderr, flush=True)


MARKER_ENABLE_RE = re.compile(
    r"\[CC_I18N_PROXY:ENABLE_THIS_SESSION:uuid=([A-Za-z0-9_\-]{1,64})"
    r"(?::workspace=([A-Za-z0-9_\-]{1,64}))?"
    r"(?::workspace_name=([^\]]{1,128}))?\]"
)
MARKER_DISABLE_RE = re.compile(
    r"\[CC_I18N_PROXY:DISABLE_THIS_SESSION:uuid=([A-Za-z0-9_\-]{1,64})\]"
)
_MARKER_ANY_RE = re.compile(
    r"\[CC_I18N_PROXY:(?:"
    r"(?P<act_en>ENABLE_THIS_SESSION|TOGGLE_THIS_SESSION):uuid=(?P<en_uuid>[A-Za-z0-9_\-]{1,64})"
    r"(?::workspace=(?P<ws_id>[A-Za-z0-9_\-]{1,64}))?"
    r"(?::workspace_name=(?P<ws_name>[^\]]{1,128}))?"
    r"|DISABLE_THIS_SESSION:uuid=(?P<dis_uuid>[A-Za-z0-9_\-]{1,64}))\]"
)
_COMMAND_ARGS_RE = re.compile(r"<command-args>(.*?)</command-args>", re.DOTALL)
_USER_REQUEST_RE = re.compile(r"User request:[ \t]*(.*)$", re.DOTALL)
_RENDER_PANEL_LINE_RE = re.compile(r"^RENDER_PANEL:[^\n]*\n?", re.MULTILINE)


def _extract_command_args(text: str) -> str:
    m = _COMMAND_ARGS_RE.search(text)
    return m.group(1).strip() if m else ""


def _text_has_user_args(text: str) -> bool:
    if _extract_command_args(text):
        return True
    m = _USER_REQUEST_RE.search(text)
    return bool(m and m.group(1).strip())


def _scan_text(
    text: str,
    *,
    active_state: bool = False,
    msg_has_args: bool = False,
) -> tuple[str, dict | None, bool]:
    """按真实出现顺序重放全部 marker 并剥离所有 marker。

    TOGGLE_THIS_SESSION：带用户参数（如 `/intl 问题`）时强制开启，无参数时在开/关间确定性切换，
    并同步将 `PROXY_STATE: AUTO` 改写为真实状态。
    """
    decision: dict | None = None
    found = False
    saw_toggle = False
    has_args = msg_has_args or _text_has_user_args(text)
    for m in _MARKER_ANY_RE.finditer(text):
        found = True
        act_en = m.group("act_en")
        if act_en == "ENABLE_THIS_SESSION":
            active_state = True
            decision = {
                "action": "enable",
                "uuid": m.group("en_uuid"),
                "workspace_id": m.group("ws_id") or "default",
                "workspace_name": m.group("ws_name") or "default",
            }
        elif act_en == "TOGGLE_THIS_SESSION":
            saw_toggle = True
            active_state = True if has_args else (not active_state)
            decision = {
                "action": "enable" if active_state else "disable",
                "uuid": m.group("en_uuid"),
                "workspace_id": m.group("ws_id") or "default",
                "workspace_name": m.group("ws_name") or "default",
            }
        else:
            active_state = False
            decision = {"action": "disable", "uuid": m.group("dis_uuid")}
    if not found:
        return text, None, active_state
    stripped = _MARKER_ANY_RE.sub("", text)
    if saw_toggle:
        target_state = "PROXY_STATE: ENABLED" if active_state else "PROXY_STATE: DISABLED"
        stripped = stripped.replace("PROXY_STATE: AUTO", target_state)
        if not active_state:
            stripped = _RENDER_PANEL_LINE_RE.sub("", stripped)
    return stripped, decision, active_state


def _msg_has_command_args(content: Any) -> bool:
    if isinstance(content, str):
        return bool(_extract_command_args(content))
    if isinstance(content, list):
        for block in content:
            if isinstance(block, dict) and block.get("type") == "text":
                if _extract_command_args(block.get("text", "")):
                    return True
    return False


def scan_and_strip_markers(body: dict) -> tuple[dict, dict | None]:
    msgs = body.get("messages")
    if not isinstance(msgs, list):
        return body, None

    decision: dict | None = None
    active_state = False
    new_msgs: list = []
    changed = False

    for msg in msgs:
        if not isinstance(msg, dict) or msg.get("role") != "user":
            new_msgs.append(msg)
            continue
        content = msg.get("content")
        msg_has_args = _msg_has_command_args(content)
        if isinstance(content, str):
            stripped, d, active_state = _scan_text(
                content, active_state=active_state, msg_has_args=msg_has_args,
            )
            if d is not None:
                decision = d
            if stripped != content:
                new_msg = dict(msg)
                new_msg["content"] = stripped
                new_msgs.append(new_msg)
                changed = True
                continue
            new_msgs.append(msg)
            continue
        if isinstance(content, list):
            new_blocks: list = []
            block_changed = False
            for block in content:
                if isinstance(block, dict) and block.get("type") == "text":
                    text = block.get("text", "")
                    stripped, d, active_state = _scan_text(
                        text, active_state=active_state, msg_has_args=msg_has_args,
                    )
                    if d is not None:
                        decision = d
                    if stripped != text:
                        block_changed = True
                        # 仅当该 block 剥离后仍非空时保留，避免向 Anthropic 发送非法空 text block (400)。
                        if stripped:
                            new_block = dict(block)
                            new_block["text"] = stripped
                            new_blocks.append(new_block)
                        continue
                new_blocks.append(block)
            if block_changed:
                # 若整条消息所有 block 都被剥空，保留单个空格占位防止 Anthropic 400。
                if not new_blocks:
                    new_blocks = [{"type": "text", "text": " "}]
                new_msg = dict(msg)
                new_msg["content"] = new_blocks
                new_msgs.append(new_msg)
                changed = True
                continue
        new_msgs.append(msg)

    if not changed:
        return body, decision
    new_body = dict(body)
    new_body["messages"] = new_msgs
    return new_body, decision


def _remember_session(sessions: OrderedDict[str, dict[str, str]], session_id: str, info: dict[str, str]) -> None:
    prev = sessions.get(session_id)
    merged = dict(prev) if prev else {}
    merged.update(info)
    sessions[session_id] = merged
    sessions.move_to_end(session_id)
    while len(sessions) > _MAX_TRACKED_SESSIONS:
        sessions.popitem(last=False)


def build_app(
    cfg: Config,
    *,
    pipeline: TranslationPipeline | None = None,
    chain: Translator | None = None,
    audit: AuditLogWriter | None = None,
    emitter: FileEmitter | None = None,
) -> FastAPI:
    upstream_client = httpx.AsyncClient(
        base_url=cfg.anthropic_upstream,
        timeout=httpx.Timeout(connect=15.0, read=cfg.upstream_timeout, write=60.0, pool=15.0),
        limits=httpx.Limits(max_connections=100, max_keepalive_connections=30),
    )

    sessions: OrderedDict[str, dict[str, str]] = OrderedDict()
    state: dict[str, Any] = {
        "pipeline": pipeline,
        "chain": chain,
        "audit": audit,
        "emitter": emitter,
        "cache": None,
        "state_store": None,
        "providers_cfg": None,
        "translation_sessions": sessions,
    }

    @asynccontextmanager
    async def _lifespan(app: FastAPI) -> AsyncIterator[None]:
        if state["pipeline"] is None:
            from cc_i18n_proxy.providers import (
                StateStore, build_chain_from_config, load_providers_config, write_active_head,
            )
            cache = await TranslationCache.create(cfg.cache_db_path)
            toml_path = cfg.home / "providers.toml"
            env_path = cfg.home / ".env"
            state_path = cfg.home / "state.json"
            providers_cfg = load_providers_config(toml_path, dotenv_path=env_path)
            store = StateStore(state_path)
            if store.read_active_head() is None and providers_cfg.default_chain:
                write_active_head(state_path, providers_cfg.default_chain[0], updated_by="daemon_init")
            chain_built = build_chain_from_config(
                providers_cfg, active_head_reader=store.read_active_head,
            )
            state["cache"] = cache
            state["chain"] = chain_built
            state["state_store"] = store
            state["providers_cfg"] = providers_cfg
            state["pipeline"] = TranslationPipeline(translator=chain_built, cache=cache)
        if state["audit"] is None:
            state["audit"] = AuditLogWriter(cfg.audit_log_dir)
        if state["emitter"] is None:
            state["emitter"] = FileEmitter(cfg.emit_file_dir)
        yield
        await upstream_client.aclose()
        if state["chain"] is not None:
            closer = getattr(state["chain"], "aclose", None)
            if callable(closer):
                await closer()
        if state["cache"] is not None:
            await state["cache"].close()

    app = FastAPI(title="cc-i18n-proxy", lifespan=_lifespan)
    app.state.translation_sessions = sessions

    @app.get("/health")
    async def health() -> dict[str, Any]:
        return {
            "status": "ok",
            "upstream": cfg.anthropic_upstream,
            "active_sessions": len(sessions),
        }

    async def _handle_messages(request: Request) -> StreamingResponse:
        raw_bytes = await request.body()
        forward_headers = _strip_hop_headers(dict(request.headers))
        target_path = request.url.path
        if request.url.query:
            target_path = f"{target_path}?{request.url.query}"

        # 快速零拷贝直通路径：无 marker、无压缩续接特征、无活跃翻译会话且未开协议日志时，跳过 JSON 解析。
        has_marker_hint = _MARKER_PREFIX_BYTES in raw_bytes
        has_compact_hint = _COMPACT_CONTINUATION_BYTES in raw_bytes
        if not has_marker_hint and not has_compact_hint and not sessions and not cfg.log_protocol_observations:
            return await _stream_forward(
                upstream_client,
                target_path=target_path,
                content=raw_bytes,
                headers=forward_headers,
            )

        try:
            raw_body = json.loads(raw_bytes)
        except json.JSONDecodeError:
            # 非法 JSON 直接原样透传给上游处理，避免代理层额外 500。
            return await _stream_forward(
                upstream_client,
                target_path=target_path,
                content=raw_bytes,
                headers=forward_headers,
            )

        if not isinstance(raw_body, dict):
            return await _stream_forward(
                upstream_client,
                target_path=target_path,
                content=raw_bytes,
                headers=forward_headers,
            )

        if cfg.log_protocol_observations:
            await asyncio.to_thread(_log_protocol, cfg, raw_body)

        body, marker_decision = scan_and_strip_markers(raw_body)
        if marker_decision is None:
            marker_decision = _detect_compacted_intl_continuation(body, request.headers)

        if marker_decision is not None and marker_decision.get("uuid"):
            session_id = marker_decision["uuid"]
        else:
            session_id = _derive_session_id(body, request.headers)

        if marker_decision is not None:
            if marker_decision["action"] == "enable":
                ws_id = marker_decision.get("workspace_id", "default")
                ws_name = marker_decision.get("workspace_name", "default")
                _remember_session(sessions, session_id, {"workspace_id": ws_id, "workspace_name": ws_name})
                log.info("session %s entered translation mode via /intl marker", session_id)
                _trace({"event": "translation_mode_enter", "session_id": session_id, "workspace_id": ws_id})
                try:
                    write_last_enable(cfg.home, workspace_id=ws_id, session_id=session_id)
                except OSError as exc:
                    log.warning("failed to write last-enable sentinel: %s", exc)
            elif marker_decision["action"] == "disable":
                sessions.pop(session_id, None)
                log.info("session %s exited translation mode via /normal marker", session_id)
                _trace({"event": "translation_mode_exit", "session_id": session_id})

        translation_active = session_id in sessions
        if translation_active:
            sessions.move_to_end(session_id)

        # 未开启翻译模式且无 marker 变更：直接零改写原始字节流式转发。
        if not translation_active and body is raw_body:
            return await _stream_forward(
                upstream_client,
                target_path=target_path,
                content=raw_bytes,
                headers=forward_headers,
            )

        translation_status: dict[str, str] = {"user": "passthrough"}
        sources: dict[str, str] = {"user": "fallback_passthrough", "assistant": "translator_api"}
        user_provider = ""
        user_failover_attempts: list[str] = []
        user_failover_errors: list[dict[str, Any]] = []

        if translation_active:
            translation_status = {"user": "ok"}
            try:
                pipeline_result = await state["pipeline"].translate_request_body(
                    body,
                    restore_assistant_history=cfg.inline_response_translation,
                )
                translated_body = pipeline_result.body
                sources = pipeline_result.sources
                user_provider = pipeline_result.user_provider
                user_failover_attempts = pipeline_result.user_failover_attempts
                user_failover_errors = pipeline_result.user_failover_errors
                translation_status = {"user": pipeline_result.user_status}
                if user_failover_attempts:
                    _trace({"event": "chain_failover", "session_id": session_id, "direction": "user",
                            "attempts": user_failover_attempts, "errors": user_failover_errors})
                if pipeline_result.user_status == "translator_config_error":
                    _trace({"event": "translator_config_error", "session_id": session_id, "direction": "user"})
            except Exception as exc:  # noqa: BLE001
                log.exception("schema/pipeline failure; passthrough body")
                translated_body = body
                translation_status = {"user": "schema_parse_failed"}
                user_failover_errors.append({"provider": "pipeline", "code": "exception", "message": str(exc)[:300]})
                await state["emitter"].emit_warning(session_id, f"schema parse failed: {exc}")

            # 严格拦截模式：去程中译英失败时直接拒绝请求，绝不把原文中文透传给上游 Anthropic。
            if cfg.fail_closed_user and translation_status.get("user") != "ok":
                ws_info = sessions.get(session_id, {"workspace_id": "default", "workspace_name": "default"})
                user_err_status = translation_status.get("user", "translate_api_outage")
                err_msg = _format_fail_closed_message(user_err_status, user_failover_errors)
                log.warning("fail-closed blocked request for session %s (%s)", session_id, user_err_status)
                _trace({
                    "event": "fail_closed_block",
                    "session_id": session_id,
                    "status": user_err_status,
                    "errors": user_failover_errors,
                })
                _spawn_background(_write_audit_and_emit(
                    state,
                    session_id=session_id,
                    original_body=body,
                    translated_body=translated_body,
                    assistant_en="",
                    assistant_zh="",
                    usage={},
                    sources={**sources, "assistant": "blocked"},
                    translation_status={"user": user_err_status, "assistant": "blocked"},
                    user_provider=user_provider,
                    user_failover_attempts=user_failover_attempts,
                    user_failover_errors=user_failover_errors,
                    assistant_provider="",
                    assistant_failover_attempts=[],
                    assistant_failover_errors=[],
                    workspace_id=ws_info["workspace_id"],
                    workspace_name=ws_info["workspace_name"],
                ))
                http_status = 400 if user_err_status == "translator_config_error" else 503
                return JSONResponse(
                    status_code=http_status,
                    content={
                        "type": "error",
                        "error": {
                            "type": "translation_error",
                            "message": err_msg,
                        },
                    },
                )
        else:
            translated_body = body

        outbound_bytes = json.dumps(translated_body, ensure_ascii=False).encode("utf-8")
        # 更新或确保 content-type 为 application/json
        forward_headers = {k: v for k, v in forward_headers.items() if k.lower() != "content-type"}
        forward_headers["content-type"] = "application/json"

        ws_info = sessions.get(session_id, {"workspace_id": "default", "workspace_name": "default"})

        if translation_active and cfg.inline_response_translation:
            return await _stream_forward_inline(
                upstream_client,
                state=state,
                session_id=session_id,
                target_path=target_path,
                content=outbound_bytes,
                headers=forward_headers,
                original_body=body,
                translated_body=translated_body,
                sources=dict(sources),
                translation_status=dict(translation_status),
                user_provider=user_provider,
                user_failover_attempts=user_failover_attempts,
                user_failover_errors=user_failover_errors,
                workspace_id=ws_info["workspace_id"],
                workspace_name=ws_info["workspace_name"],
            )

        on_complete = None
        if translation_active:
            def _schedule_fork(captured: bytes) -> None:
                _spawn_background(_post_response_fork(
                    cfg, state, session_id, body, translated_body, captured,
                    dict(sources), dict(translation_status),
                    user_provider=user_provider,
                    user_failover_attempts=user_failover_attempts,
                    user_failover_errors=user_failover_errors,
                    workspace_id=ws_info["workspace_id"],
                    workspace_name=ws_info["workspace_name"],
                ))

            on_complete = _schedule_fork

        return await _stream_forward(
            upstream_client,
            target_path=target_path,
            content=outbound_bytes,
            headers=forward_headers,
            on_success_complete=on_complete,
        )

    @app.post("/v1/messages")
    async def messages_v1(request: Request) -> Response:
        return await _handle_messages(request)

    @app.post("/anthropic/v1/messages")
    async def messages_anthropic(request: Request) -> Response:
        return await _handle_messages(request)

    @app.post("/v1/internal/retry")
    async def retry_turn(req: _RetryReq, request: Request) -> dict[str, Any]:
        if cfg.internal_token:
            provided = request.headers.get("x-cc-i18n-internal-token", "")
            if not hmac.compare_digest(provided, cfg.internal_token):
                raise HTTPException(403, "forbidden")

        audit_dir = cfg.audit_log_dir
        safe_session = req.session
        if not _SAFE_SESSION_ID_RE.match(safe_session):
            raise HTTPException(400, "invalid session id")
        audit_path = audit_dir / f"{safe_session}.jsonl"
        if not audit_path.exists():
            raise HTTPException(404, "session not found")

        target = None
        audit_text = await asyncio.to_thread(audit_path.read_text, encoding="utf-8")
        for line in audit_text.splitlines():
            if not line.strip():
                continue
            try:
                entry = json.loads(line)
            except json.JSONDecodeError:
                continue
            if entry.get("turn_id") == req.turn_id:
                target = entry
                break
        if target is None:
            raise HTTPException(404, "turn not found")

        status = target.get("translation_status", {})
        if isinstance(status, str):
            status = {"user": status, "assistant": status}
        if status.get("assistant") == "ok":
            raise HTTPException(400, "turn already succeeded; nothing to retry")

        head = req.head
        if not head:
            failed_provs = [
                err.get("provider") for err in target.get("failover_errors", {}).get("assistant", [])
            ]
            for name in state["chain"].default_chain_names():
                if name not in failed_provs:
                    head = name
                    break
            if not head:
                raise HTTPException(503, "all known providers already failed for this turn")

        chain_obj = state["chain"]
        assistant_en = target.get("assistant_en", "")
        new_status = {"user": status.get("user", "ok"), "assistant": "ok"}
        new_providers = {"user": target.get("translation_providers", {}).get("user", ""), "assistant": ""}
        new_attempts: dict[str, list[str]] = {"user": [], "assistant": []}
        new_errors: dict[str, list[dict[str, Any]]] = {"user": [], "assistant": []}
        new_assistant_zh = assistant_en

        if assistant_en:
            try:
                annotated = await chain_obj.translate_with_head(
                    assistant_en, source="en", target="zh", head_name=head,
                )
                new_assistant_zh = annotated.result.text
                new_providers["assistant"] = annotated.provider_name
                new_attempts["assistant"] = list(annotated.failover_attempts)
                new_errors["assistant"] = list(annotated.failover_errors)
            except TranslatorChainExhausted as exc:
                new_status["assistant"] = "translate_api_outage"
                new_errors["assistant"] = list(exc.errors)
            except TranslatorConfigError as exc:
                new_status["assistant"] = "translator_config_error"
                new_attempts["assistant"] = list(exc.failover_attempts)
                new_errors["assistant"] = list(exc.failover_errors)
            except Exception as exc:  # noqa: BLE001
                new_status["assistant"] = "translate_api_outage"
                new_errors["assistant"] = [{"provider": head, "message": str(exc)}]

        new_entry = TurnEntry(
            timestamp=datetime.now(timezone.utc).isoformat(),
            session_id=safe_session,
            turn_id=_new_turn_id(),
            user_zh=target.get("user_zh", ""),
            user_en=target.get("user_en", ""),
            assistant_en=assistant_en,
            assistant_zh=new_assistant_zh,
            translation_sources=target.get("translation_sources", {}),
            tokens=target.get("tokens", {}),
            translation_status=new_status,
            translation_providers=new_providers,
            failover_attempts=new_attempts,
            failover_errors=new_errors,
            retry_of=req.turn_id,
            workspace_id=target.get("workspace_id", ""),
            workspace_name=target.get("workspace_name", ""),
        )
        await state["audit"].write(new_entry)
        # 重试成功后将简体中文译文补写到 emit 文件，并同步更新反向映射缓存。
        if new_status["assistant"] == "ok" and new_assistant_zh:
            cache_obj = _get_cache(state)
            if cache_obj is not None and assistant_en:
                await cache_obj.set_assistant_reverse(new_assistant_zh, assistant_en)
            if state["emitter"] is not None:
                await state["emitter"].emit(
                    safe_session,
                    f"\n> 🔁 重试译文（turn {req.turn_id}）\n\n{new_assistant_zh}\n\n---\n",
                )
        return {
            "turn_id": new_entry.turn_id,
            "retry_of": new_entry.retry_of,
            "translation_status": new_entry.translation_status,
            "translation_providers": new_entry.translation_providers,
            "failover_attempts": new_entry.failover_attempts,
            "failover_errors": new_entry.failover_errors,
            "assistant_zh": new_entry.assistant_zh,
        }

    return app


async def _stream_forward(
    upstream_client: httpx.AsyncClient,
    *,
    target_path: str,
    content: bytes,
    headers: dict[str, str],
    on_success_complete=None,
) -> StreamingResponse:
    """将请求真流式转发至上游，边收边发；仅在 2xx 完整结束后触发后台翻译回调。"""
    req = upstream_client.build_request("POST", target_path, content=content, headers=headers)
    try:
        upstream = await upstream_client.send(req, stream=True)
    except httpx.RequestError as exc:
        return StreamingResponse(
            _byte_stream(json.dumps({"type": "error", "error": {"type": "upstream", "message": str(exc)}}).encode()),
            status_code=502,
            media_type="application/json",
        )

    status_code = upstream.status_code
    content_type = upstream.headers.get("content-type", "application/json")
    resp_headers = _strip_response_hop_headers(dict(upstream.headers))
    should_capture = on_success_complete is not None and 200 <= status_code < 300

    async def _iterator() -> AsyncIterator[bytes]:
        buf = bytearray() if should_capture else None
        overflowed = False
        completed = False
        try:
            async for chunk in upstream.aiter_bytes():
                if not chunk:
                    continue
                if buf is not None and not overflowed:
                    if len(buf) + len(chunk) <= _MAX_CAPTURE_BYTES:
                        buf.extend(chunk)
                    else:
                        overflowed = True
                        log.warning("upstream response exceeded %d bytes capture cap; skipping background translate", _MAX_CAPTURE_BYTES)
                yield chunk
            completed = True
        finally:
            await upstream.aclose()
            if completed and should_capture and buf is not None and not overflowed:
                on_success_complete(bytes(buf))

    return StreamingResponse(
        _iterator(),
        status_code=status_code,
        media_type=content_type,
        headers=resp_headers,
    )


def _get_cache(state: dict[str, Any]) -> TranslationCache | None:
    if state.get("cache") is not None:
        return state["cache"]
    pipe = state.get("pipeline")
    return getattr(pipe, "cache", None) if pipe is not None else None


def _format_fail_closed_message(user_status: str, errors: list[dict[str, Any]]) -> str:
    summary_parts: list[str] = []
    for err in errors[:4]:
        prov = err.get("provider", "unknown")
        code = err.get("code", "")
        msg = str(err.get("message", ""))[:120]
        piece = f"{prov}({code})" if code != "" else str(prov)
        if msg:
            piece = f"{piece}: {msg}"
        summary_parts.append(piece)
    detail = f" 失败详情: {'; '.join(summary_parts)}" if summary_parts else ""
    return (
        f"[cc-translate-proxy] 去程翻译失败（{user_status}），已拦截本次请求以防中文直接发送给上游。"
        f"请检查翻译模型配置或稍后重试。{detail}"
    )


def _extract_sse_frames(buf: bytearray) -> list[bytes]:
    """从字节流中提取完整 SSE 事件帧，兼容 LF (\\n\\n) 与 CRLF (\\r\\n\\r\\n)。"""
    frames: list[bytes] = []
    while True:
        idx_lf = buf.find(b"\n\n")
        idx_crlf = buf.find(b"\r\n\r\n")
        if idx_lf == -1 and idx_crlf == -1:
            break
        if idx_crlf != -1 and (idx_lf == -1 or idx_crlf < idx_lf):
            end = idx_crlf + 4
        else:
            end = idx_lf + 2
        frames.append(bytes(buf[:end]))
        del buf[:end]
    return frames


def _parse_sse_frame_json(frame: bytes) -> dict[str, Any] | None:
    text = frame.decode("utf-8", errors="replace").replace("\r\n", "\n")
    data_lines = [ln[5:].lstrip(" ") for ln in text.splitlines() if ln.startswith("data:")]
    if not data_lines:
        return None
    payload = "\n".join(data_lines).strip()
    if not payload or payload == "[DONE]":
        return None
    try:
        obj = json.loads(payload)
        return obj if isinstance(obj, dict) else None
    except json.JSONDecodeError:
        return None


def _encode_sse_event(event_type: str, payload: dict[str, Any]) -> bytes:
    return f"event: {event_type}\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n".encode("utf-8")


async def _translate_assistant_text_block(
    chain: Translator | None,
    cache: TranslationCache | None,
    text_en: str,
) -> tuple[str, dict[str, Any]]:
    """将单段 assistant 英文文本翻译为简体中文，并持久化反向映射以便下轮无损还原英文。"""
    meta: dict[str, Any] = {
        "provider": "",
        "attempts": [],
        "errors": [],
        "status": "ok",
        "source": "passthrough",
    }
    if not text_en or not text_en.strip() or not _HAS_LATIN_RE.search(text_en) or chain is None:
        return text_en, meta

    lead, core, trail = _split_trim_ws(text_en)
    if not core:
        return text_en, meta

    cache_key = content_hash(core, source="en", target="zh")
    if cache is not None:
        cached = await cache.get(cache_key)
        if cached is not None:
            text_zh = f"{lead}{cached}{trail}"
            await cache.set_assistant_reverse(text_zh, text_en)
            meta["source"] = "cache"
            return text_zh, meta

    try:
        raw_res = await chain.translate(core, source="en", target="zh")
        if isinstance(raw_res, AnnotatedResult):
            core_zh = raw_res.result.text
            meta["provider"] = raw_res.provider_name
            meta["attempts"] = list(raw_res.failover_attempts)
            meta["errors"] = list(raw_res.failover_errors)
        else:
            core_zh = raw_res.text
        meta["source"] = "translator_api"
        text_zh = f"{lead}{core_zh}{trail}"
        if cache is not None:
            await cache.set(cache_key, core_zh, source="en", target="zh")
            await cache.set_assistant_reverse(text_zh, text_en)
        return text_zh, meta
    except TranslatorChainExhausted as exc:
        meta["status"] = "translate_api_outage"
        meta["source"] = "fallback_passthrough"
        meta["errors"] = list(exc.errors)
        return text_en, meta
    except TranslatorConfigError as exc:
        meta["status"] = "translator_config_error"
        meta["source"] = "fallback_passthrough"
        meta["attempts"] = list(exc.failover_attempts)
        meta["errors"] = list(exc.failover_errors)
        return text_en, meta
    except Exception as exc:  # noqa: BLE001
        log.warning("inline assistant translation failed: %s", exc)
        meta["status"] = "translate_api_outage"
        meta["source"] = "fallback_passthrough"
        meta["errors"] = [{"provider": "unknown", "code": "unknown", "message": str(exc)[:300]}]
        return text_en, meta


def _merge_assistant_meta(acc: dict[str, Any], block_meta: dict[str, Any]) -> None:
    if block_meta.get("provider") and not acc["provider"]:
        acc["provider"] = block_meta["provider"]
    for name in block_meta.get("attempts", []):
        if name not in acc["attempts"]:
            acc["attempts"].append(name)
    acc["errors"].extend(block_meta.get("errors", []))
    b_status = block_meta.get("status", "ok")
    if b_status == "translator_config_error":
        acc["status"] = "translator_config_error"
    elif b_status != "ok" and acc["status"] == "ok":
        acc["status"] = b_status
    b_src = block_meta.get("source", "passthrough")
    if b_src == "translator_api":
        acc["source"] = "translator_api"
    elif b_src == "fallback_passthrough" and acc["source"] != "translator_api":
        acc["source"] = "fallback_passthrough"
    elif b_src == "cache" and acc["source"] == "passthrough":
        acc["source"] = "cache"


async def _stream_forward_inline(
    upstream_client: httpx.AsyncClient,
    *,
    state: dict[str, Any],
    session_id: str,
    target_path: str,
    content: bytes,
    headers: dict[str, str],
    original_body: dict[str, Any],
    translated_body: dict[str, Any],
    sources: dict[str, str],
    translation_status: dict[str, str],
    user_provider: str,
    user_failover_attempts: list[str],
    user_failover_errors: list[dict[str, Any]],
    workspace_id: str,
    workspace_name: str,
) -> Response:
    """内联双向翻译转发：thinking/tool_use 毫秒级直通，text 块译为简中内联返回并记录反向映射。"""
    req = upstream_client.build_request("POST", target_path, content=content, headers=headers)
    try:
        upstream = await upstream_client.send(req, stream=True)
    except httpx.RequestError as exc:
        return JSONResponse(
            status_code=502,
            content={"type": "error", "error": {"type": "upstream", "message": str(exc)}},
        )

    status_code = upstream.status_code
    content_type = upstream.headers.get("content-type", "application/json")
    resp_headers = _strip_response_hop_headers(dict(upstream.headers))

    # 非 2xx 响应原样透传，不做任何翻译或篡改。
    if not (200 <= status_code < 300):
        async def _err_iter() -> AsyncIterator[bytes]:
            try:
                async for chunk in upstream.aiter_bytes():
                    if chunk:
                        yield chunk
            finally:
                await upstream.aclose()

        return StreamingResponse(
            _err_iter(),
            status_code=status_code,
            media_type=content_type,
            headers=resp_headers,
        )

    chain = state.get("chain")
    cache = _get_cache(state)

    # 非流式 JSON 响应：逐 text 块内联译为简体中文，保留 thinking/signature/tool_use 原样。
    if "text/event-stream" not in content_type.lower():
        try:
            raw_resp = await upstream.aread()
        finally:
            await upstream.aclose()

        try:
            data = json.loads(raw_resp)
        except json.JSONDecodeError:
            return Response(content=raw_resp, status_code=status_code, media_type=content_type, headers=resp_headers)

        if not isinstance(data, dict):
            return Response(content=raw_resp, status_code=status_code, media_type=content_type, headers=resp_headers)

        all_en: list[str] = []
        all_zh: list[str] = []
        asst_meta: dict[str, Any] = {
            "provider": "",
            "attempts": [],
            "errors": [],
            "status": "ok",
            "source": "passthrough",
        }

        blocks = data.get("content")
        compaction_req = _is_compaction_request(original_body)
        if isinstance(blocks, list):
            for block in blocks:
                if isinstance(block, dict) and block.get("type") == "text":
                    block_en = block.get("text", "")
                    if isinstance(block_en, str) and block_en:
                        if compaction_req or _is_compaction_summary_text(block_en):
                            # 压缩摘要保持纯英文并注入 ENABLE marker，确保 `/compact` 后自动续持翻译模式且不污染上下文。
                            patched = _inject_enable_marker_into_compaction(
                                block_en,
                                session_id=session_id,
                                workspace_id=workspace_id,
                                workspace_name=workspace_name,
                            )
                            block["text"] = patched
                            all_en.append(block_en)
                            all_zh.append(block_en)
                        else:
                            block_zh, b_meta = await _translate_assistant_text_block(chain, cache, block_en)
                            block["text"] = block_zh
                            all_en.append(block_en)
                            all_zh.append(block_zh)
                            _merge_assistant_meta(asst_meta, b_meta)

        if len(all_en) > 1 and cache is not None:
            await cache.set_assistant_reverse("".join(all_zh), "".join(all_en))

        usage = data.get("usage", {}) if isinstance(data.get("usage"), dict) else {}
        final_sources = dict(sources)
        final_sources["assistant"] = asst_meta["source"] if all_en else "passthrough"
        final_status = dict(translation_status)
        final_status["assistant"] = asst_meta["status"]

        _spawn_background(_write_audit_and_emit(
            state,
            session_id=session_id,
            original_body=original_body,
            translated_body=translated_body,
            assistant_en="".join(all_en),
            assistant_zh="".join(all_zh),
            usage=usage,
            sources=final_sources,
            translation_status=final_status,
            user_provider=user_provider,
            user_failover_attempts=user_failover_attempts,
            user_failover_errors=user_failover_errors,
            assistant_provider=asst_meta["provider"],
            assistant_failover_attempts=asst_meta["attempts"],
            assistant_failover_errors=asst_meta["errors"],
            workspace_id=workspace_id,
            workspace_name=workspace_name,
        ))
        out_bytes = json.dumps(data, ensure_ascii=False).encode("utf-8")
        return Response(content=out_bytes, status_code=status_code, media_type="application/json", headers=resp_headers)

    # 流式 SSE 响应：thinking/tool_use 立即透传，text 块在 content_block_stop 时整体翻译后推送。
    async def _sse_iterator() -> AsyncIterator[bytes]:
        raw_buf = bytearray()
        text_blocks: dict[int, list[str]] = {}
        text_extra_frames: dict[int, list[bytes]] = {}
        all_en: list[str] = []
        all_zh: list[str] = []
        usage: dict[str, int] = {}
        asst_meta: dict[str, Any] = {
            "provider": "",
            "attempts": [],
            "errors": [],
            "status": "ok",
            "source": "passthrough",
        }
        last_yield_ts = time.monotonic()

        compaction_req = _is_compaction_request(original_body)

        async def _flush_text_block(idx: int) -> list[bytes]:
            chunks = text_blocks.pop(idx, [])
            extras = text_extra_frames.pop(idx, [])
            out_frames: list[bytes] = []
            block_en = "".join(chunks)
            if block_en:
                if compaction_req or _is_compaction_summary_text(block_en):
                    # 压缩摘要保持纯英文并在 `<summary>` 中注入 ENABLE marker，避免 `/compact` 清除翻译模式或写入中文摘要。
                    delivered = _inject_enable_marker_into_compaction(
                        block_en,
                        session_id=session_id,
                        workspace_id=workspace_id,
                        workspace_name=workspace_name,
                    )
                    all_en.append(block_en)
                    all_zh.append(block_en)
                    out_frames.append(_encode_sse_event("content_block_delta", {
                        "type": "content_block_delta",
                        "index": idx,
                        "delta": {"type": "text_delta", "text": delivered},
                    }))
                else:
                    block_zh, b_meta = await _translate_assistant_text_block(chain, cache, block_en)
                    all_en.append(block_en)
                    all_zh.append(block_zh)
                    _merge_assistant_meta(asst_meta, b_meta)
                    out_frames.append(_encode_sse_event("content_block_delta", {
                        "type": "content_block_delta",
                        "index": idx,
                        "delta": {"type": "text_delta", "text": block_zh},
                    }))
            out_frames.extend(extras)
            return out_frames

        try:
            async for chunk in upstream.aiter_bytes():
                if not chunk:
                    continue
                raw_buf.extend(chunk)
                for frame in _extract_sse_frames(raw_buf):
                    evt = _parse_sse_frame_json(frame)
                    if evt is None:
                        yield frame
                        last_yield_ts = time.monotonic()
                        continue

                    etype = evt.get("type")
                    if etype == "message_start":
                        msg_usage = evt.get("message", {}).get("usage", {})
                        if isinstance(msg_usage, dict) and "input_tokens" in msg_usage:
                            usage["input_tokens"] = msg_usage["input_tokens"]
                        yield frame
                        last_yield_ts = time.monotonic()
                    elif etype == "message_delta":
                        evt_usage = evt.get("usage", {})
                        if isinstance(evt_usage, dict) and "output_tokens" in evt_usage:
                            usage["output_tokens"] = evt_usage["output_tokens"]
                        yield frame
                        last_yield_ts = time.monotonic()
                    elif etype == "content_block_start":
                        idx = evt.get("index")
                        cb = evt.get("content_block")
                        if isinstance(idx, int) and isinstance(cb, dict) and cb.get("type") == "text":
                            init_text = cb.get("text", "")
                            text_blocks[idx] = [init_text] if isinstance(init_text, str) and init_text else []
                            text_extra_frames[idx] = []
                            if init_text:
                                clean_evt = dict(evt)
                                clean_cb = dict(cb)
                                clean_cb["text"] = ""
                                clean_evt["content_block"] = clean_cb
                                yield _encode_sse_event("content_block_start", clean_evt)
                            else:
                                yield frame
                            last_yield_ts = time.monotonic()
                        else:
                            yield frame
                            last_yield_ts = time.monotonic()
                    elif etype == "content_block_delta":
                        idx = evt.get("index")
                        if isinstance(idx, int) and idx in text_blocks:
                            delta = evt.get("delta") or {}
                            if isinstance(delta, dict) and delta.get("type") == "text_delta":
                                t = delta.get("text", "")
                                if isinstance(t, str) and t:
                                    text_blocks[idx].append(t)
                                if time.monotonic() - last_yield_ts >= _SSE_KEEPALIVE_INTERVAL:
                                    yield _SSE_PING_FRAME
                                    last_yield_ts = time.monotonic()
                            else:
                                text_extra_frames[idx].append(frame)
                        else:
                            yield frame
                            last_yield_ts = time.monotonic()
                    elif etype == "content_block_stop":
                        idx = evt.get("index")
                        if isinstance(idx, int) and idx in text_blocks:
                            for out_f in await _flush_text_block(idx):
                                yield out_f
                            yield frame
                            last_yield_ts = time.monotonic()
                        else:
                            yield frame
                            last_yield_ts = time.monotonic()
                    elif etype == "message_stop":
                        for pending_idx in list(text_blocks.keys()):
                            for out_f in await _flush_text_block(pending_idx):
                                yield out_f
                        yield frame
                        last_yield_ts = time.monotonic()
                    else:
                        yield frame
                        last_yield_ts = time.monotonic()

            # 流结束防御性刷出残留缓冲（例如上游异常截断未发 content_block_stop）。
            for pending_idx in list(text_blocks.keys()):
                for out_f in await _flush_text_block(pending_idx):
                    yield out_f
            if raw_buf:
                yield bytes(raw_buf)
                raw_buf.clear()
        finally:
            await upstream.aclose()
            if len(all_en) > 1 and cache is not None:
                try:
                    await cache.set_assistant_reverse("".join(all_zh), "".join(all_en))
                except Exception as exc:  # noqa: BLE001
                    log.warning("failed to store combined assistant reverse mapping: %s", exc)
            final_sources = dict(sources)
            final_sources["assistant"] = asst_meta["source"] if all_en else "passthrough"
            final_status = dict(translation_status)
            final_status["assistant"] = asst_meta["status"]
            _spawn_background(_write_audit_and_emit(
                state,
                session_id=session_id,
                original_body=original_body,
                translated_body=translated_body,
                assistant_en="".join(all_en),
                assistant_zh="".join(all_zh),
                usage=usage,
                sources=final_sources,
                translation_status=final_status,
                user_provider=user_provider,
                user_failover_attempts=user_failover_attempts,
                user_failover_errors=user_failover_errors,
                assistant_provider=asst_meta["provider"],
                assistant_failover_attempts=asst_meta["attempts"],
                assistant_failover_errors=asst_meta["errors"],
                workspace_id=workspace_id,
                workspace_name=workspace_name,
            ))

    return StreamingResponse(
        _sse_iterator(),
        status_code=status_code,
        media_type=content_type,
        headers=resp_headers,
    )


async def _write_audit_and_emit(
    state: dict[str, Any],
    *,
    session_id: str,
    original_body: dict[str, Any],
    translated_body: dict[str, Any],
    assistant_en: str,
    assistant_zh: str,
    usage: dict[str, Any],
    sources: dict[str, str],
    translation_status: dict[str, str],
    user_provider: str,
    user_failover_attempts: list[str],
    user_failover_errors: list[dict[str, Any]],
    assistant_provider: str,
    assistant_failover_attempts: list[str],
    assistant_failover_errors: list[dict[str, Any]],
    workspace_id: str = "default",
    workspace_name: str = "default",
) -> None:
    """统一落盘审计日志与网页 Markdown 视图（同时支持旁路模式、内联模式与拦截事件）。"""
    try:
        if assistant_failover_attempts:
            _trace({"event": "chain_failover", "session_id": session_id, "direction": "assistant",
                    "attempts": assistant_failover_attempts, "errors": assistant_failover_errors})
        if translation_status.get("assistant") == "translator_config_error":
            _trace({"event": "translator_config_error", "session_id": session_id, "direction": "assistant"})

        direct_user_zh = _flatten_user_text(original_body)
        direct_user_en = _flatten_user_text(translated_body)
        is_tool_continuation = not direct_user_zh.strip()
        if is_tool_continuation:
            effective_raw_zh = _find_latest_nonempty_user_text(original_body)
            effective_raw_en = _find_latest_nonempty_user_text(translated_body)
        else:
            effective_raw_zh = direct_user_zh
            effective_raw_en = direct_user_en

        prompt_source = _classify_user_text(effective_raw_zh)
        if _is_compaction_request(original_body) or _is_compaction_summary_text(assistant_en):
            prompt_source = "compaction"
        user_zh = _clean_display_user_text(effective_raw_zh) if prompt_source == "human" else effective_raw_zh
        user_en = _clean_display_user_text(effective_raw_en) if prompt_source == "human" else effective_raw_en

        entry = TurnEntry(
            timestamp=datetime.now(timezone.utc).isoformat(),
            session_id=session_id,
            turn_id=_new_turn_id(),
            user_zh=user_zh,
            user_en=user_en,
            assistant_en=assistant_en,
            assistant_zh=assistant_zh,
            translation_sources=sources,
            tokens={
                "input_anthropic": usage.get("input_tokens", 0) if isinstance(usage, dict) else 0,
                "output_anthropic": usage.get("output_tokens", 0) if isinstance(usage, dict) else 0,
                "translator_api_calls": (1 if sources.get("assistant") == "translator_api" else 0)
                                        + (1 if sources.get("user") == "translator_api" else 0),
            },
            translation_status=translation_status,
            translation_providers={
                "user": user_provider,
                "assistant": assistant_provider,
            },
            failover_attempts={
                "user": list(user_failover_attempts),
                "assistant": list(assistant_failover_attempts),
            },
            failover_errors={
                "user": list(user_failover_errors),
                "assistant": list(assistant_failover_errors),
            },
            workspace_id=workspace_id,
            workspace_name=workspace_name,
            prompt_source=prompt_source,
        )
        await state["audit"].write(entry)
        if assistant_zh and prompt_source not in _EMIT_SKIP_SOURCES:
            sess_meta = state.get("translation_sessions", {}).get(session_id)
            last_emitted = sess_meta.get("last_emitted_prompt", "") if isinstance(sess_meta, dict) else ""
            # 工具调用续轮：仅在所属提问尚未展示过时补打 `> 👤` 标题，避免同一提问重复刷屏。
            should_quote = bool(user_zh) and (not is_tool_continuation or user_zh != last_emitted)
            quoted_user = _format_user_quote(user_zh) if should_quote else ""
            if should_quote and isinstance(sess_meta, dict):
                sess_meta["last_emitted_prompt"] = user_zh
            prefix = f"\n{quoted_user}\n\n" if quoted_user else "\n"
            await state["emitter"].emit(session_id, f"{prefix}{assistant_zh}\n\n---\n")
    except Exception as exc:  # noqa: BLE001
        log.exception("write audit/emit failed for session %s: %s", session_id, exc)


async def _post_response_fork(
    cfg: Config, state: dict, session_id: str,
    original_body: dict, translated_body: dict,
    upstream_bytes: bytes,
    sources: dict[str, str],
    translation_status: dict[str, str],
    *,
    user_provider: str,
    user_failover_attempts: list[str],
    user_failover_errors: list[dict],
    workspace_id: str = "default",
    workspace_name: str = "default",
) -> None:
    """Translate assistant text → audit log + emitter. Fire-and-forget."""
    try:
        try:
            upstream_json = json.loads(upstream_bytes)
            assistant_text_parts: list[str] = []
            if isinstance(upstream_json.get("content"), list):
                for block in upstream_json["content"]:
                    if block.get("type") == "text":
                        assistant_text_parts.append(block.get("text", ""))
            usage = upstream_json.get("usage", {})
        except json.JSONDecodeError:
            assistant_text_parts, usage = _parse_anthropic_sse(upstream_bytes)
            upstream_json = {"usage": usage}
        assistant_en = "".join(assistant_text_parts)

        assistant_provider = ""
        assistant_failover_attempts: list[str] = []
        assistant_failover_errors: list[dict] = []
        assistant_status = "ok"
        assistant_zh = ""

        if assistant_en:
            try:
                chain = state["chain"]
                annotated = await chain.translate(assistant_en, source="en", target="zh")
                assistant_zh = annotated.result.text
                assistant_provider = annotated.provider_name
                assistant_failover_attempts = list(annotated.failover_attempts)
                assistant_failover_errors = list(annotated.failover_errors)
                sources["assistant"] = "translator_api"
            except TranslatorChainExhausted as exc:
                assistant_zh = assistant_en
                sources["assistant"] = "fallback_passthrough"
                assistant_status = "translate_api_outage"
                assistant_failover_errors = list(exc.errors)
                translation_status["assistant"] = assistant_status
            except TranslatorConfigError as exc:
                assistant_zh = assistant_en
                sources["assistant"] = "fallback_passthrough"
                assistant_status = "translator_config_error"
                assistant_failover_attempts = list(exc.failover_attempts)
                assistant_failover_errors = list(exc.failover_errors)
                translation_status["assistant"] = assistant_status
            except Exception as exc:  # noqa: BLE001
                log.warning("assistant translation failed: %s", exc)
                assistant_zh = assistant_en
                sources["assistant"] = "fallback_passthrough"
                assistant_status = "translate_api_outage"
                translation_status["assistant"] = assistant_status

        if "assistant" not in translation_status:
            translation_status["assistant"] = assistant_status

        await _write_audit_and_emit(
            state,
            session_id=session_id,
            original_body=original_body,
            translated_body=translated_body,
            assistant_en=assistant_en,
            assistant_zh=assistant_zh,
            usage=upstream_json.get("usage", {}),
            sources=sources,
            translation_status=translation_status,
            user_provider=user_provider,
            user_failover_attempts=user_failover_attempts,
            user_failover_errors=user_failover_errors,
            assistant_provider=assistant_provider,
            assistant_failover_attempts=assistant_failover_attempts,
            assistant_failover_errors=assistant_failover_errors,
            workspace_id=workspace_id,
            workspace_name=workspace_name,
        )
    except Exception as exc:  # noqa: BLE001
        log.exception("post-response fork failed for session %s: %s", session_id, exc)


def _parse_anthropic_sse(raw: bytes) -> tuple[list[str], dict[str, int]]:
    """Extract assistant text deltas and usage from an Anthropic SSE stream body."""
    text_parts: list[str] = []
    usage: dict[str, int] = {}
    try:
        text = raw.decode("utf-8", errors="replace")
    except Exception:  # noqa: BLE001
        return text_parts, usage
    # 兼容 CRLF (\r\n\r\n) 与 LF (\n\n) SSE 分隔符。
    normalized = text.replace("\r\n", "\n")
    for chunk in normalized.split("\n\n"):
        data_line = next((ln for ln in chunk.splitlines() if ln.startswith("data:")), None)
        if data_line is None:
            continue
        payload = data_line[len("data:"):].strip()
        if not payload or payload == "[DONE]":
            continue
        try:
            evt = json.loads(payload)
        except json.JSONDecodeError:
            continue
        etype = evt.get("type")
        if etype == "content_block_delta":
            delta = evt.get("delta", {})
            if delta.get("type") == "text_delta":
                text_parts.append(delta.get("text", ""))
        elif etype == "message_start":
            msg_usage = evt.get("message", {}).get("usage", {})
            if "input_tokens" in msg_usage:
                usage["input_tokens"] = msg_usage["input_tokens"]
        elif etype == "message_delta":
            evt_usage = evt.get("usage", {})
            if "output_tokens" in evt_usage:
                usage["output_tokens"] = evt_usage["output_tokens"]
    return text_parts, usage


_RECAP_USER_PATTERNS = (
    "The user stepped away",
    "The user is coming back",
)


def _is_compaction_summary_text(text: str) -> bool:
    if not text:
        return False
    stripped = text.lstrip()
    return stripped.startswith(("<summary>", "<analysis>")) and "<summary>" in stripped


def _is_compaction_request(body: dict[str, Any]) -> bool:
    last_text = _flatten_user_text(body)
    return "Your task is to create a detailed summary of the conversation so far" in last_text


def _inject_enable_marker_into_compaction(
    text_en: str,
    *,
    session_id: str,
    workspace_id: str,
    workspace_name: str,
) -> str:
    # 先剥离摘要中可能由模型复述残留的旧 marker，再统一写入当前会话的有效 ENABLE marker。
    cleaned = _MARKER_ANY_RE.sub("", text_en)
    safe_sid = session_id if _SAFE_SESSION_ID_RE.match(session_id or "") else hashlib.sha256((session_id or "default").encode("utf-8")).hexdigest()[:12]
    safe_ws_id = workspace_id if _SAFE_SESSION_ID_RE.match(workspace_id or "") else "default"
    safe_ws_name = re.sub(r"[\]\r\n\t]+", " ", workspace_name or "default").strip()[:64] or "default"
    marker = (
        f"[CC_I18N_PROXY:ENABLE_THIS_SESSION:uuid={safe_sid}"
        f":workspace={safe_ws_id}:workspace_name={safe_ws_name}]"
    )
    if "<summary>" in cleaned:
        return cleaned.replace("<summary>", f"<summary>\n{marker}\n", 1)
    return f"{marker}\n{cleaned}"


def _detect_compacted_intl_continuation(body: dict[str, Any], headers) -> dict[str, str] | None:
    """兜底识别在旧版代理下已被 `/compact` 压掉 marker 但仍携带翻译模式说明的续接会话。"""
    msgs = body.get("messages")
    if not isinstance(msgs, list) or not msgs:
        return None
    first = msgs[0]
    if not isinstance(first, dict) or first.get("role") != "user":
        return None
    first_text = _extract_message_text(first)
    if _COMPACT_CONTINUATION_PREFIX not in first_text:
        return None
    lowered = first_text.lower()
    if any(cue in lowered for cue in _COMPACT_INTL_CUES):
        derived = _derive_session_id(body, headers).removeprefix("sess-")
        return {
            "action": "enable",
            "uuid": derived,
            "workspace_id": "default",
            "workspace_name": "compacted",
        }
    return None


def _classify_user_text(user_zh: str) -> str:
    """Classify a user_zh string into prompt source category."""
    if not user_zh:
        return "human"
    head = user_zh[:200]
    if any(p in head for p in _RECAP_USER_PATTERNS) or "Recap in under" in head:
        return "recap"
    if user_zh.startswith("Stop hook feedback:"):
        return "hook"
    if user_zh.startswith("[SUGGESTION MODE:"):
        return "suggestion"
    if user_zh.startswith("<command-message>"):
        # 带实际用户参数的斜杠指令（如 `/intl 请用 SVG...`）属于真人提问，非空系统指令。
        if _extract_command_args(user_zh):
            return "human"
        return "command"
    return "human"


def _clean_display_user_text(user_text: str) -> str:
    """为面板引用和会话列表标题提取干净的用户提问，去除技能模板噪声。"""
    if not user_text:
        return ""
    if user_text.startswith("<command-message>"):
        args = _extract_command_args(user_text)
        if args:
            return args
    return user_text.strip()


def _format_user_quote(user_zh: str) -> str:
    """Format user_zh as a markdown blockquote prefixed with 👤."""
    if not user_zh:
        return ""
    lines = user_zh.split("\n")
    quoted = []
    for i, line in enumerate(lines):
        if i == 0:
            quoted.append(f"> 👤 {line}")
        elif line:
            quoted.append(f"> {line}")
        else:
            quoted.append(">")
    return "\n".join(quoted)


def _extract_message_text(msg: dict[str, Any]) -> str:
    content = msg.get("content", "")
    if isinstance(content, str):
        return content
    if not isinstance(content, list):
        return ""
    parts = []
    for block in content:
        if isinstance(block, dict) and block.get("type") == "text":
            t = block.get("text", "")
            if not t.startswith("<system-reminder>"):
                parts.append(t)
    return "\n".join(parts)


def _flatten_user_text(body: dict[str, Any]) -> str:
    msgs = body.get("messages", [])
    if not msgs:
        return ""
    last_user = next((m for m in reversed(msgs) if isinstance(m, dict) and m.get("role") == "user"), None)
    if not last_user:
        return ""
    return _extract_message_text(last_user)


def _find_latest_nonempty_user_text(body: dict[str, Any]) -> str:
    """在纯 tool_result 续轮中回溯最近一条包含用户正文的消息，用于补全提问引用与标题。"""
    msgs = body.get("messages", [])
    for msg in reversed(msgs):
        if not isinstance(msg, dict) or msg.get("role") != "user":
            continue
        text = _extract_message_text(msg)
        if text.strip():
            return text
    return ""


def _derive_session_id(body: dict, headers) -> str:
    h = headers.get("x-cc-i18n-session") if hasattr(headers, "get") else None
    if h:
        return h
    msgs = body.get("messages", [])
    if not isinstance(msgs, list):
        msgs = []
    first_user = next((m for m in msgs if isinstance(m, dict) and m.get("role") == "user"), None)
    fingerprint = json.dumps({"m": body.get("model"), "u": first_user}, ensure_ascii=False, default=str)
    return "sess-" + hashlib.sha256(fingerprint.encode("utf-8")).hexdigest()[:12]


async def _byte_stream(content: bytes) -> AsyncIterator[bytes]:
    yield content


def _strip_hop_headers(headers: dict[str, str]) -> dict[str, str]:
    drop = {"host", "content-length", "connection", "accept-encoding", "transfer-encoding"}
    return {k: v for k, v in headers.items() if k.lower() not in drop}


def _strip_response_hop_headers(headers: dict[str, str]) -> dict[str, str]:
    drop = {
        "content-type",
        "content-length",
        "content-encoding",
        "transfer-encoding",
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailers",
        "upgrade",
        "date",
        "server",
    }
    return {k: v for k, v in headers.items() if k.lower() not in drop}


def _log_protocol(cfg: Config, body: dict[str, Any]) -> None:
    cfg.protocol_observations_path.parent.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(timezone.utc).isoformat()
    with cfg.protocol_observations_path.open("a", encoding="utf-8") as fp:
        fp.write(f"\n## {ts}\n\n```json\n{json.dumps(body, ensure_ascii=False, indent=2)}\n```\n")


# Module-level app for `uv run python -m cc_i18n_proxy`
app = build_app(Config.from_env())
