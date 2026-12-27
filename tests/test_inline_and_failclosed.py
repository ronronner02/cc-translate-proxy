"""Tests for inline bidirectional response translation, lossless history restoration, and fail-closed interception."""
from __future__ import annotations

import json
import time
from unittest.mock import AsyncMock

import httpx
import pytest
import respx
from fastapi.testclient import TestClient

from cc_i18n_proxy.audit import AuditLogWriter
from cc_i18n_proxy.cache import TranslationCache
from cc_i18n_proxy.config import Config
from cc_i18n_proxy.emitter import FileEmitter
from cc_i18n_proxy.pipeline import TranslationPipeline
from cc_i18n_proxy.server import _classify_user_text, _parse_anthropic_sse, build_app
from cc_i18n_proxy.translator import (
    AuthError,
    NamedAdapter,
    OpenAICompatAdapter,
    RateLimitError,
    TranslationResult,
    TranslatorChain,
)

_UUID = "cafe1234beef"
_ENABLE = f"[CC_I18N_PROXY:ENABLE_THIS_SESSION:uuid={_UUID}:workspace=ws1:workspace_name=demo]"


def _make_app(tmp_path, monkeypatch, *, inline: bool = True, fail_closed: bool = True, chain=None):
    monkeypatch.setenv("CC_I18N_PROXY_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("CC_I18N_PROXY_EMIT_DIR", str(tmp_path / "emit"))
    monkeypatch.setenv("CC_I18N_INLINE_RESPONSE", "1" if inline else "0")
    monkeypatch.setenv("CC_I18N_FAIL_CLOSED_USER", "1" if fail_closed else "0")
    cfg = Config.from_env()
    return cfg


@pytest.fixture
async def inline_env(tmp_path, monkeypatch):
    cfg = _make_app(tmp_path, monkeypatch, inline=True, fail_closed=True)
    cache = await TranslationCache.create(cfg.cache_db_path)

    mapping = {
        ("你好，帮我写个文件", "zh", "en"): "Hello, please write a file for me.",
        ("继续优化一下", "zh", "en"): "Please optimize it further.",
        ("I created pelican.html for you.", "en", "zh"): "我已为你创建了 pelican.html。",
        ("All optimized now!", "en", "zh"): "现在已经全部优化完成！",
        ("历史中文回复", "zh", "en"): "Historical Chinese reply.",
    }

    async def _translate(text: str, *, source: str, target: str) -> TranslationResult:
        out = mapping.get((text, source, target))
        if out is None:
            out = f"[{target}:{text}]"
        return TranslationResult(text=out, source_lang=source, target_lang=target)

    adapter = AsyncMock()
    adapter.translate.side_effect = _translate
    named = NamedAdapter(name="lite", adapter=adapter)
    chain = TranslatorChain(
        default_chain=[named],
        enabled_by_name={"lite": named},
        active_head_reader=lambda: None,
    )
    pipeline = TranslationPipeline(translator=chain, cache=cache)
    audit = AuditLogWriter(cfg.audit_log_dir)
    emitter = FileEmitter(cfg.emit_file_dir)
    app = build_app(cfg, pipeline=pipeline, chain=chain, audit=audit, emitter=emitter)
    with TestClient(app) as client:
        yield client, adapter, cfg, cache
    await cache.close()


def _sse_stream_bytes(events: list[tuple[str, dict]]) -> bytes:
    parts = []
    for ev_name, payload in events:
        parts.append(f"event: {ev_name}\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n")
    return "".join(parts).encode("utf-8")


@respx.mock
def test_inline_sse_translates_text_preserves_thinking_and_tool_use_and_restores_history(inline_env):
    client, adapter, cfg, _cache = inline_env

    sse_turn1 = _sse_stream_bytes([
        ("message_start", {
            "type": "message_start",
            "message": {"id": "msg_1", "type": "message", "role": "assistant", "content": [], "usage": {"input_tokens": 100}},
        }),
        ("content_block_start", {
            "type": "content_block_start", "index": 0,
            "content_block": {"type": "thinking", "thinking": ""},
        }),
        ("content_block_delta", {
            "type": "content_block_delta", "index": 0,
            "delta": {"type": "thinking_delta", "thinking": "Let me plan the file."},
        }),
        ("content_block_delta", {
            "type": "content_block_delta", "index": 0,
            "delta": {"type": "signature_delta", "signature": "SIG_EXACT_12345"},
        }),
        ("content_block_stop", {"type": "content_block_stop", "index": 0}),
        ("content_block_start", {
            "type": "content_block_start", "index": 1,
            "content_block": {"type": "tool_use", "id": "toolu_1", "name": "Write", "input": {}},
        }),
        ("content_block_delta", {
            "type": "content_block_delta", "index": 1,
            "delta": {"type": "input_json_delta", "partial_json": '{"path":"pelican.html"}'},
        }),
        ("content_block_stop", {"type": "content_block_stop", "index": 1}),
        ("content_block_start", {
            "type": "content_block_start", "index": 2,
            "content_block": {"type": "text", "text": ""},
        }),
        ("content_block_delta", {
            "type": "content_block_delta", "index": 2,
            "delta": {"type": "text_delta", "text": "I created "},
        }),
        ("content_block_delta", {
            "type": "content_block_delta", "index": 2,
            "delta": {"type": "text_delta", "text": "pelican.html for you."},
        }),
        ("content_block_stop", {"type": "content_block_stop", "index": 2}),
        ("message_delta", {"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 42}}),
        ("message_stop", {"type": "message_stop"}),
    ])

    sse_turn2 = _sse_stream_bytes([
        ("message_start", {
            "type": "message_start",
            "message": {"id": "msg_2", "type": "message", "role": "assistant", "content": [], "usage": {"input_tokens": 120}},
        }),
        ("content_block_start", {
            "type": "content_block_start", "index": 0,
            "content_block": {"type": "text", "text": ""},
        }),
        ("content_block_delta", {
            "type": "content_block_delta", "index": 0,
            "delta": {"type": "text_delta", "text": "All optimized now!"},
        }),
        ("content_block_stop", {"type": "content_block_stop", "index": 0}),
        ("message_delta", {"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 10}}),
        ("message_stop", {"type": "message_stop"}),
    ])

    route = respx.post("https://api.anthropic.com/v1/messages").mock(
        side_effect=[
            httpx.Response(200, content=sse_turn1, headers={"content-type": "text/event-stream"}),
            httpx.Response(200, content=sse_turn2, headers={"content-type": "text/event-stream"}),
        ]
    )

    # 第一轮：发送中文，收到内联简体中文 SSE
    r1 = client.post(
        "/v1/messages",
        json={
            "model": "claude-opus-5-6",
            "stream": True,
            "messages": [{"role": "user", "content": f"{_ENABLE}你好，帮我写个文件"}],
        },
    )
    assert r1.status_code == 200
    body1 = r1.content.decode("utf-8")
    # thinking、signature、tool_use 原样无损
    assert "Let me plan the file." in body1
    assert "SIG_EXACT_12345" in body1
    assert r'{\"path\":\"pelican.html\"}' in body1
    # 正文已内联翻译为简体中文
    text_parts, usage = _parse_anthropic_sse(r1.content)
    assert "".join(text_parts) == "我已为你创建了 pelican.html。"
    assert usage == {"input_tokens": 100, "output_tokens": 42}

    # 确认没有重复调用 en->zh 翻译（内联翻译与审计/渲染共享一次调用）
    en_to_zh_calls = [c for c in adapter.translate.await_args_list if c.kwargs.get("source") == "en"]
    assert len(en_to_zh_calls) == 1

    # 等待后台 emit 落盘
    emit_file = cfg.emit_file_dir / f"cc-i18n-{_UUID}.md"
    deadline = time.monotonic() + 3.0
    while time.monotonic() < deadline and not emit_file.exists():
        time.sleep(0.02)
    assert emit_file.exists()
    assert "我已为你创建了 pelican.html。" in emit_file.read_text(encoding="utf-8")

    # 第二轮：客户端把第一轮收到的中文 assistant 历史回传，代理应无损还原回原始英文且 0 次额外翻译
    adapter.translate.reset_mock()
    r2 = client.post(
        "/v1/messages",
        json={
            "model": "claude-opus-5-6",
            "stream": True,
            "messages": [
                {"role": "user", "content": f"{_ENABLE}你好，帮我写个文件"},
                {
                    "role": "assistant",
                    "content": [
                        {"type": "thinking", "thinking": "Let me plan the file.", "signature": "SIG_EXACT_12345"},
                        {"type": "tool_use", "id": "toolu_1", "name": "Write", "input": {"path": "pelican.html"}},
                        {"type": "text", "text": "我已为你创建了 pelican.html。", "cache_control": {"type": "ephemeral"}},
                    ],
                },
                {"role": "user", "content": "继续优化一下"},
            ],
        },
    )
    assert r2.status_code == 200
    text_parts_2, _ = _parse_anthropic_sse(r2.content)
    assert "".join(text_parts_2) == "现在已经全部优化完成！"

    # 检查发往上游的 Turn 2 请求体：assistant 文本精确还原为原英文，thinking/tool_use/cache_control 原样保留
    sent2 = json.loads(route.calls[1].request.content)
    asst_blocks = sent2["messages"][1]["content"]
    assert asst_blocks[0] == {"type": "thinking", "thinking": "Let me plan the file.", "signature": "SIG_EXACT_12345"}
    assert asst_blocks[1] == {"type": "tool_use", "id": "toolu_1", "name": "Write", "input": {"path": "pelican.html"}}
    assert asst_blocks[2] == {
        "type": "text",
        "text": "I created pelican.html for you.",
        "cache_control": {"type": "ephemeral"},
    }
    # Turn 2 的 zh->en 翻译只翻译了新提问「继续优化一下」，没有为还原 assistant 历史发起 API 调用
    zh_calls_2 = [c.args[0] for c in adapter.translate.await_args_list if c.kwargs.get("source") == "zh"]
    assert zh_calls_2 == ["继续优化一下"]


@respx.mock
def test_inline_json_response_and_assistant_cache_miss_fallback(inline_env):
    client, _adapter, _cfg, _cache = inline_env
    route = respx.post("https://api.anthropic.com/v1/messages").mock(
        return_value=httpx.Response(
            200,
            json={
                "id": "msg_json",
                "type": "message",
                "role": "assistant",
                "content": [
                    {"type": "thinking", "thinking": "Internal English thought.", "signature": "SIG_JSON"},
                    {"type": "text", "text": "I created pelican.html for you."},
                ],
                "usage": {"input_tokens": 10, "output_tokens": 20},
            },
        )
    )
    resp = client.post(
        "/v1/messages",
        json={
            "model": "claude-opus-5-6",
            "stream": False,
            "messages": [
                {"role": "user", "content": f"{_ENABLE}你好，帮我写个文件"},
                {"role": "assistant", "content": "历史中文回复"},
                {"role": "user", "content": "继续优化一下"},
            ],
        },
    )
    assert resp.status_code == 200
    payload = resp.json()
    assert payload["content"][0] == {"type": "thinking", "thinking": "Internal English thought.", "signature": "SIG_JSON"}
    assert payload["content"][1] == {"type": "text", "text": "我已为你创建了 pelican.html。"}

    # 未命中反向缓存的 assistant 中文历史也已兜底译为英文再发上游
    sent = json.loads(route.calls[0].request.content)
    assert sent["messages"][1]["content"] == "Historical Chinese reply."


@respx.mock
@pytest.mark.asyncio
async def test_fail_closed_blocks_upstream_on_outage_and_auth_error(tmp_path, monkeypatch):
    cfg = _make_app(tmp_path, monkeypatch, inline=True, fail_closed=True)
    cache = await TranslationCache.create(cfg.cache_db_path)

    adapter = AsyncMock()
    adapter.translate.side_effect = RateLimitError("429 quota")
    named = NamedAdapter(name="lite", adapter=adapter)
    chain = TranslatorChain(default_chain=[named], enabled_by_name={"lite": named}, active_head_reader=lambda: None)
    pipeline = TranslationPipeline(translator=chain, cache=cache)
    audit = AuditLogWriter(cfg.audit_log_dir)
    emitter = FileEmitter(cfg.emit_file_dir)
    app = build_app(cfg, pipeline=pipeline, chain=chain, audit=audit, emitter=emitter)

    upstream_route = respx.post("https://api.anthropic.com/v1/messages").mock(
        return_value=httpx.Response(200, json={"id": "should_not_be_called", "content": []})
    )

    with TestClient(app) as client:
        # 1. 去程翻译整链失败 -> 必须直接拦截并返回 503，绝不请求上游
        r_outage = client.post(
            "/v1/messages",
            json={"model": "x", "messages": [{"role": "user", "content": f"{_ENABLE}绝不能泄漏的中文"}]},
        )
        assert r_outage.status_code == 503
        err = r_outage.json()
        assert err["type"] == "error"
        assert err["error"]["type"] == "translation_error"
        assert "已拦截" in err["error"]["message"]
        assert upstream_route.call_count == 0

        # 2. 鉴权/配置错误 (401) -> 返回 400 并拦截
        adapter.translate.side_effect = AuthError("401 invalid key")
        r_auth = client.post(
            "/v1/messages",
            json={"model": "x", "messages": [{"role": "user", "content": f"{_ENABLE}另一句中文"}]},
        )
        assert r_auth.status_code == 400
        assert upstream_route.call_count == 0

        # 3. 纯英文消息无需翻译 -> 不拦截，正常直发上游
        r_en = client.post(
            "/v1/messages",
            json={"model": "x", "messages": [{"role": "user", "content": f"{_ENABLE}Pure English request"}]},
        )
        assert r_en.status_code == 200
        assert upstream_route.call_count == 1

    await cache.close()


@respx.mock
@pytest.mark.asyncio
async def test_inline_response_falls_back_to_english_if_return_translation_fails(tmp_path, monkeypatch):
    cfg = _make_app(tmp_path, monkeypatch, inline=True, fail_closed=True)
    cache = await TranslationCache.create(cfg.cache_db_path)

    async def _side_effect(text: str, *, source: str, target: str) -> TranslationResult:
        if source == "zh":
            return TranslationResult(text="Hello", source_lang=source, target_lang=target)
        raise RateLimitError("return leg 429")

    adapter = AsyncMock()
    adapter.translate.side_effect = _side_effect
    named = NamedAdapter(name="lite", adapter=adapter)
    chain = TranslatorChain(default_chain=[named], enabled_by_name={"lite": named}, active_head_reader=lambda: None)
    pipeline = TranslationPipeline(translator=chain, cache=cache)
    audit = AuditLogWriter(cfg.audit_log_dir)
    emitter = FileEmitter(cfg.emit_file_dir)
    app = build_app(cfg, pipeline=pipeline, chain=chain, audit=audit, emitter=emitter)

    sse = _sse_stream_bytes([
        ("message_start", {"type": "message_start", "message": {"id": "m", "usage": {"input_tokens": 5}}}),
        ("content_block_start", {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
        ("content_block_delta", {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "Completed work!"}}),
        ("content_block_stop", {"type": "content_block_stop", "index": 0}),
        ("message_stop", {"type": "message_stop"}),
    ])
    respx.post("https://api.anthropic.com/v1/messages").mock(
        return_value=httpx.Response(200, content=sse, headers={"content-type": "text/event-stream"})
    )

    with TestClient(app) as client:
        resp = client.post(
            "/v1/messages",
            json={"model": "x", "stream": True, "messages": [{"role": "user", "content": f"{_ENABLE}你好"}]},
        )
        assert resp.status_code == 200
        parts, _ = _parse_anthropic_sse(resp.content)
        assert "".join(parts) == "Completed work!"

    await cache.close()


@pytest.mark.asyncio
async def test_relay_upstream_error_404_and_empty_runtime_failover():
    p1 = OpenAICompatAdapter(base_url="https://relay.test/v1", api_key="k", model="m1", timeout=5.0)
    p2 = OpenAICompatAdapter(base_url="https://relay.test/v1", api_key="k", model="m2", timeout=5.0)
    n1 = NamedAdapter(name="p1", adapter=p1)
    n2 = NamedAdapter(name="p2", adapter=p2)
    chain = TranslatorChain(default_chain=[n1, n2], enabled_by_name={"p1": n1, "p2": n2}, active_head_reader=lambda: None)

    with respx.mock(base_url="https://relay.test/v1") as router:
        router.post("/chat/completions").mock(
            side_effect=[
                httpx.Response(404, json={"error": {"code": 404, "type": "upstream_error", "message": "404"}}),
                httpx.Response(200, json={"choices": [{"message": {"content": "降级成功"}}]}),
            ]
        )
        res = await chain.translate("ok", source="en", target="zh")
    assert res.provider_name == "p2"
    assert res.result.text == "降级成功"
    assert res.failover_attempts == ["p1"]

    with respx.mock(base_url="https://relay.test/v1") as router:
        router.post("/chat/completions").mock(
            side_effect=[
                httpx.Response(200, json={"choices": [{"message": {"content": ""}}]}),
                httpx.Response(200, json={"choices": [{"message": {"content": "空响应兜底"}}]}),
            ]
        )
        res2 = await chain.translate("ok2", source="en", target="zh")
    assert res2.provider_name == "p2"
    assert res2.result.text == "空响应兜底"
    await chain.aclose()


def test_suggestion_mode_classified_and_skipped():
    assert _classify_user_text("[SUGGESTION MODE: Suggest what the user might naturally type next]") == "suggestion"
