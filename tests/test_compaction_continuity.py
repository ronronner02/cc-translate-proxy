"""Tests for preserving /intl translation mode across Claude Code /compact auto-compaction."""
from __future__ import annotations

import json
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
from cc_i18n_proxy.server import _parse_anthropic_sse, build_app
from cc_i18n_proxy.translator import NamedAdapter, TranslationResult, TranslatorChain

_UUID = "8f595408e636"
_ENABLE = f"[CC_I18N_PROXY:ENABLE_THIS_SESSION:uuid={_UUID}:workspace=ws999:workspace_name=zodiac]"


def _sse_text(text: str) -> bytes:
    events = [
        ("message_start", {"type": "message_start", "message": {"id": "m", "usage": {"input_tokens": 50}}}),
        ("content_block_start", {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
        ("content_block_delta", {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": text}}),
        ("content_block_stop", {"type": "content_block_stop", "index": 0}),
        ("message_delta", {"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 20}}),
        ("message_stop", {"type": "message_stop"}),
    ]
    return "".join(f"event: {ev}\ndata: {json.dumps(p, ensure_ascii=False)}\n\n" for ev, p in events).encode("utf-8")


@pytest.fixture
async def compact_client(tmp_path, monkeypatch):
    monkeypatch.setenv("CC_I18N_PROXY_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("CC_I18N_PROXY_EMIT_DIR", str(tmp_path / "emit"))
    monkeypatch.setenv("CC_I18N_INLINE_RESPONSE", "1")
    monkeypatch.setenv("CC_I18N_FAIL_CLOSED_USER", "1")
    cfg = Config.from_env()
    cache = await TranslationCache.create(cfg.cache_db_path)

    async def _translate(text: str, *, source: str, target: str) -> TranslationResult:
        if source == "zh":
            return TranslationResult(text=f"EN({text})", source_lang=source, target_lang=target)
        return TranslationResult(text=f"中文({text})", source_lang=source, target_lang=target)

    adapter = AsyncMock()
    adapter.translate.side_effect = _translate
    named = NamedAdapter(name="lite", adapter=adapter)
    chain = TranslatorChain(default_chain=[named], enabled_by_name={"lite": named}, active_head_reader=lambda: None)
    pipeline = TranslationPipeline(translator=chain, cache=cache)
    app = build_app(
        cfg,
        pipeline=pipeline,
        chain=chain,
        audit=AuditLogWriter(cfg.audit_log_dir),
        emitter=FileEmitter(cfg.emit_file_dir),
    )
    with TestClient(app) as client:
        yield client, adapter, cfg
    await cache.close()


@respx.mock
def test_compaction_summary_stays_english_injects_marker_and_survives_next_turn(compact_client):
    client, adapter, _cfg = compact_client
    summary_en = "<summary>\n## 1. Primary Request\nUser enabled /intl.\n</summary>"
    route = respx.post("https://api.anthropic.com/v1/messages").mock(
        side_effect=[
            httpx.Response(200, content=_sse_text(summary_en), headers={"content-type": "text/event-stream"}),
            httpx.Response(200, content=_sse_text("All checks passed."), headers={"content-type": "text/event-stream"}),
        ]
    )

    # 1. 触发压缩摘要轮：代理应保留纯英文 <summary> 并在内部注入 ENABLE marker，不翻译成中文
    r_compact = client.post(
        "/v1/messages",
        json={
            "model": "claude-opus-5-6",
            "stream": True,
            "messages": [
                {"role": "user", "content": f"{_ENABLE}请帮我排查问题"},
                {"role": "user", "content": "Your task is to create a detailed summary of the conversation so far."},
            ],
        },
    )
    assert r_compact.status_code == 200
    parts, _ = _parse_anthropic_sse(r_compact.content)
    delivered_summary = "".join(parts)
    assert "<summary>\n[CC_I18N_PROXY:ENABLE_THIS_SESSION:uuid=8f595408e636:workspace=ws999:workspace_name=zodiac]\n" in delivered_summary
    assert "User enabled /intl." in delivered_summary
    assert "中文(" not in delivered_summary

    # 2. 压缩后的下一轮：Claude Code 用提取的 <summary> 替换历史 messages[0]，不再有旧 /intl 消息
    inner_summary = delivered_summary.replace("<summary>", "").replace("</summary>", "").strip()
    compacted_msg0 = (
        "This session is being continued from a previous conversation that ran out of context.\n\n"
        f"Summary:\n{inner_summary}"
    )
    r_next = client.post(
        "/v1/messages",
        json={
            "model": "claude-opus-5-6",
            "stream": True,
            "messages": [
                {"role": "user", "content": compacted_msg0},
                {"role": "user", "content": "现在可以发布吗？"},
            ],
        },
    )
    assert r_next.status_code == 200
    parts2, _ = _parse_anthropic_sse(r_next.content)
    assert "".join(parts2) == "中文(All checks passed.)"

    # 发往上游的请求必须剥离 marker 且将新提问翻成英文
    sent2 = json.loads(route.calls[1].request.content)
    assert "[CC_I18N_PROXY:" not in sent2["messages"][0]["content"]
    assert sent2["messages"][1]["content"] == "EN(现在可以发布吗？)"


@respx.mock
def test_retroactive_already_compacted_session_auto_recovers_and_respects_normal(compact_client):
    client, _adapter, _cfg = compact_client
    route = respx.post("https://api.anthropic.com/v1/messages").mock(
        side_effect=[
            httpx.Response(200, content=_sse_text("Ready to deploy."), headers={"content-type": "text/event-stream"}),
            httpx.Response(200, content=_sse_text("Back to English."), headers={"content-type": "text/event-stream"}),
        ]
    )

    # 模拟旧版代理已压缩、marker 丢失但摘要仍含「已启用翻译代理模式」的在途会话
    legacy_compacted_msg0 = (
        "This session is being continued from a previous conversation that ran out of context.\n\n"
        "Summary:\n## 1. 主要请求与意图\n用户调用了 `/intl`（已启用翻译代理模式；请以清晰自然的英文回复）。"
    )
    r1 = client.post(
        "/v1/messages",
        json={
            "model": "claude-opus-5-6",
            "stream": True,
            "messages": [
                {"role": "user", "content": legacy_compacted_msg0},
                {"role": "user", "content": "继续推进下一步"},
            ],
        },
    )
    assert r1.status_code == 200
    parts1, _ = _parse_anthropic_sse(r1.content)
    assert "".join(parts1) == "中文(Ready to deploy.)"
    sent1 = json.loads(route.calls[0].request.content)
    assert sent1["messages"][1]["content"] == "EN(继续推进下一步)"

    # 若用户后续明确输入 /normal（DISABLE marker），应正常退出翻译模式恢复英文直通
    r2 = client.post(
        "/v1/messages",
        json={
            "model": "claude-opus-5-6",
            "stream": True,
            "messages": [
                {"role": "user", "content": legacy_compacted_msg0},
                {"role": "user", "content": "[CC_I18N_PROXY:DISABLE_THIS_SESSION:uuid=deadbeef1234]"},
            ],
        },
    )
    assert r2.status_code == 200
    parts2, _ = _parse_anthropic_sse(r2.content)
    assert "".join(parts2) == "Back to English."


@respx.mock
def test_sess_prefixed_uuid_marker_in_compacted_summary_matches_strips_and_translates(compact_client):
    """复现线上 bug：压缩注入的 uuid=sess-1ca66c5d46fd 因含非 hex 字符曾被正则漏匹配。"""
    client, _adapter, _cfg = compact_client
    route = respx.post("https://api.anthropic.com/v1/messages").mock(
        return_value=httpx.Response(
            200,
            content=_sse_text("All tasks finished."),
            headers={"content-type": "text/event-stream"},
        )
    )

    compacted_with_sess_uuid = (
        "This session is being continued from a previous conversation that ran out of context.\n\n"
        "[CC_I18N_PROXY:ENABLE_THIS_SESSION:uuid=sess-1ca66c5d46fd:workspace=default:workspace_name=compacted]\n"
        "(Translation mode is on: I reply in clear natural English and the proxy translates to Simplified Chinese.)"
    )
    r = client.post(
        "/v1/messages",
        json={
            "model": "claude-opus-5-6",
            "stream": True,
            "messages": [
                {"role": "user", "content": compacted_with_sess_uuid},
                {"role": "user", "content": "帮我看下当前状态"},
            ],
        },
    )
    assert r.status_code == 200
    parts, _ = _parse_anthropic_sse(r.content)
    assert "".join(parts) == "中文(All tasks finished.)"

    sent = json.loads(route.calls[0].request.content)
    assert "[CC_I18N_PROXY:" not in sent["messages"][0]["content"]
    assert sent["messages"][1]["content"] == "EN(帮我看下当前状态)"
