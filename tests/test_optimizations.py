"""Regression tests for streaming, proxy middleware, Simplified Chinese, security, and failover fixes."""
from __future__ import annotations

import importlib
import json
from unittest.mock import AsyncMock

import httpx
import pytest
import respx
from fastapi.testclient import TestClient

from cc_i18n_proxy.audit import AuditLogWriter
from cc_i18n_proxy.cache import TranslationCache, content_hash
from cc_i18n_proxy.config import Config
from cc_i18n_proxy.emitter import FileEmitter
from cc_i18n_proxy.pipeline import TranslationPipeline
from cc_i18n_proxy.providers.config import build_chain_from_config, load_providers_config
from cc_i18n_proxy.server import build_app, scan_and_strip_markers
from cc_i18n_proxy.translator import (
    NamedAdapter,
    OpenAICompatAdapter,
    TranslationResult,
    TranslatorChain,
    TranslatorConfigError,
)


def test_cache_hash_separates_directions():
    h_zh_en = content_hash("hello", source="zh", target="en")
    h_en_zh = content_hash("hello", source="en", target="zh")
    h_bare = content_hash("hello")
    assert h_zh_en != h_en_zh
    assert h_zh_en != h_bare


def test_ordered_multi_marker_last_wins():
    u = "a1b2c3d4e5f6"
    text = (
        f"[CC_I18N_PROXY:DISABLE_THIS_SESSION:uuid={u}] "
        f"[CC_I18N_PROXY:ENABLE_THIS_SESSION:uuid={u}:workspace=ws1:workspace_name=Repo] 你好"
    )
    body = {"messages": [{"role": "user", "content": text}]}
    out, decision = scan_and_strip_markers(body)
    assert decision == {
        "action": "enable",
        "uuid": u,
        "workspace_id": "ws1",
        "workspace_name": "Repo",
    }
    assert out["messages"][0]["content"].strip() == "你好"


def test_marker_strip_removes_empty_text_block_from_list():
    u = "a1b2c3d4e5f6"
    body = {
        "messages": [
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": f"[CC_I18N_PROXY:ENABLE_THIS_SESSION:uuid={u}]"},
                    {"type": "text", "text": "帮我看看代码"},
                ],
            }
        ]
    }
    out, decision = scan_and_strip_markers(body)
    assert decision["action"] == "enable"
    blocks = out["messages"][0]["content"]
    assert len(blocks) == 1
    assert blocks[0]["text"] == "帮我看看代码"


@pytest.mark.asyncio
async def test_sdk_429_triggers_chain_failover():
    class _FakeSDK429(Exception):
        code = 429
        message = "quota exceeded"

    a_adapter = AsyncMock()
    a_adapter.translate.side_effect = _FakeSDK429("quota exceeded")
    b_adapter = AsyncMock()
    b_adapter.translate.return_value = TranslationResult(text="成功", source_lang="en", target_lang="zh")

    a = NamedAdapter(name="gemini", adapter=a_adapter)
    b = NamedAdapter(name="futureppo", adapter=b_adapter)
    chain = TranslatorChain(default_chain=[a, b], enabled_by_name={"gemini": a, "futureppo": b}, active_head_reader=lambda: None)

    res = await chain.translate("ok", source="en", target="zh")
    assert res.provider_name == "futureppo"
    assert res.result.text == "成功"
    assert res.failover_attempts == ["gemini"]
    assert res.failover_errors[0]["code"] == 429


@pytest.mark.asyncio
async def test_sdk_401_short_circuits_as_config_error():
    class _FakeSDK401(Exception):
        code = 401
        message = "bad api key"

    a_adapter = AsyncMock()
    a_adapter.translate.side_effect = _FakeSDK401("bad api key")
    b_adapter = AsyncMock()

    a = NamedAdapter(name="gemini", adapter=a_adapter)
    b = NamedAdapter(name="futureppo", adapter=b_adapter)
    chain = TranslatorChain(default_chain=[a, b], enabled_by_name={"gemini": a, "futureppo": b}, active_head_reader=lambda: None)

    with pytest.raises(TranslatorConfigError) as exc_info:
        await chain.translate("ok", source="en", target="zh")
    assert exc_info.value.provider == "gemini"
    assert b_adapter.translate.await_count == 0


@pytest.mark.asyncio
async def test_openai_compat_reasoning_effort_and_timeout_from_toml(tmp_path, monkeypatch):
    monkeypatch.setenv("FUTUREPPO_API_KEY", "sk-test")
    toml_path = tmp_path / "providers.toml"
    toml_path.write_text(
        """
default_chain = ["futureppo"]
[providers.futureppo]
kind = "openai-compat"
base_url = "https://api.futureppo.top/v1"
api_key_env = "FUTUREPPO_API_KEY"
model = "cerebras/gpt-oss-120b"
display_name = "FuturePPO"
timeout = 25.0
reasoning_effort = "low"
""",
        encoding="utf-8",
    )
    cfg = load_providers_config(toml_path)
    chain = build_chain_from_config(cfg, active_head_reader=lambda: None)
    adapter = chain.enabled_adapters()["futureppo"].adapter
    assert isinstance(adapter, OpenAICompatAdapter)

    with respx.mock(base_url="https://api.futureppo.top/v1") as router:
        route = router.post("/chat/completions").mock(
            return_value=httpx.Response(200, json={"choices": [{"message": {"content": "测试结果"}}]})
        )
        res = await adapter.translate("test result", source="en", target="zh")
    assert res.text == "测试结果"
    sent = json.loads(route.calls.last.request.read())
    assert sent["reasoning_effort"] == "low"
    await chain.aclose()


@pytest.mark.asyncio
async def test_pipeline_deduplicates_identical_chinese_blocks(tmp_path):
    cache = await TranslationCache.create(tmp_path / "cache.db")
    translator = AsyncMock()
    translator.translate.return_value = TranslationResult(text="Hello", source_lang="zh", target_lang="en")
    pipeline = TranslationPipeline(translator=translator, cache=cache)

    body = {
        "messages": [
            {"role": "user", "content": "你好世界"},
            {"role": "assistant", "content": "ok"},
            {"role": "user", "content": "你好世界"},
        ]
    }
    res = await pipeline.translate_request_body(body)
    assert translator.translate.await_count == 1
    assert res.body["messages"][0]["content"] == "Hello"
    assert res.body["messages"][2]["content"] == "Hello"
    await cache.close()


@pytest.fixture
async def proxy_client(tmp_path, monkeypatch):
    monkeypatch.setenv("CC_I18N_PROXY_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("CC_I18N_PROXY_EMIT_DIR", str(tmp_path / "emit"))
    monkeypatch.setenv("CC_I18N_INTERNAL_TOKEN", "secret-internal-token")
    cfg = Config.from_env()
    cache = await TranslationCache.create(cfg.cache_db_path)
    translator = AsyncMock()
    translator.translate.side_effect = lambda text, source, target: TranslationResult(
        text="Hello" if source == "zh" else "你好简体",
        source_lang=source,
        target_lang=target,
    )
    named = NamedAdapter(name="mock", adapter=translator)
    chain = TranslatorChain(default_chain=[named], enabled_by_name={"mock": named}, active_head_reader=lambda: None)
    pipeline = TranslationPipeline(translator=chain, cache=cache)
    audit = AuditLogWriter(cfg.audit_log_dir)
    emitter = FileEmitter(cfg.emit_file_dir)
    app = build_app(cfg, pipeline=pipeline, chain=chain, audit=audit, emitter=emitter)
    with TestClient(app) as client:
        yield client, translator, cfg
    await cache.close()


@respx.mock
def test_passthrough_preserves_exact_bytes_query_string_and_headers(proxy_client):
    client, translator, _cfg = proxy_client
    route = respx.post("https://api.anthropic.com/v1/messages?beta=true").mock(
        return_value=httpx.Response(
            200,
            content=b'event: message_start\ndata: {"type":"message_start"}\n\n',
            headers={
                "content-type": "text/event-stream",
                "x-request-id": "req_12345",
                "anthropic-ratelimit-requests-remaining": "99",
            },
        )
    )
    raw_payload = b'{"model":"claude-sonnet-4-6",  "messages":[{"role":"user","content":"\xe4\xbd\xa0\xe5\xa5\xbd"}]}'
    resp = client.post(
        "/v1/messages?beta=true",
        content=raw_payload,
        headers={"content-type": "application/json", "x-api-key": "test"},
    )
    assert resp.status_code == 200
    assert resp.headers["x-request-id"] == "req_12345"
    assert resp.headers["anthropic-ratelimit-requests-remaining"] == "99"
    assert route.calls.last.request.content == raw_payload
    assert translator.translate.await_count == 0


@respx.mock
def test_anthropic_prefixed_route_and_health(proxy_client):
    client, _translator, _cfg = proxy_client
    health = client.get("/health")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"

    route = respx.post("https://api.anthropic.com/anthropic/v1/messages?beta=true").mock(
        return_value=httpx.Response(200, json={"id": "m1", "content": [{"type": "text", "text": "ok"}]})
    )
    resp = client.post(
        "/anthropic/v1/messages?beta=true",
        json={"model": "claude-sonnet-4-6", "messages": [{"role": "user", "content": "hi"}]},
    )
    assert resp.status_code == 200
    assert route.called


def test_internal_retry_requires_token_when_configured(proxy_client):
    client, _translator, _cfg = proxy_client
    resp = client.post("/v1/internal/retry", json={"session": "abc", "turn_id": 1})
    assert resp.status_code == 403
    resp2 = client.post(
        "/v1/internal/retry",
        json={"session": "abc", "turn_id": 1},
        headers={"x-cc-i18n-internal-token": "secret-internal-token"},
    )
    assert resp2.status_code == 404  # Passed auth, reached session check


def test_render_subpath_and_token_auth_and_simplified_chinese(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    (home / "audit").mkdir()
    (home / "emit").mkdir()
    (home / "providers.toml").write_text(
        'default_chain = ["a"]\n[providers.a]\n'
        'kind="openai-compat"\nbase_url="u"\napi_key_env="K"\nmodel="m"\ndisplay_name="A"\n',
        encoding="utf-8",
    )
    (home / "audit" / "sess1234.jsonl").write_text(
        json.dumps({"turn_id": 1, "session_id": "sess1234", "workspace_id": "W1", "workspace_name": "项目A"}) + "\n",
        encoding="utf-8",
    )
    (home / "emit" / "cc-i18n-sess1234.md").write_text("# 测试内容", encoding="utf-8")

    monkeypatch.setenv("K", "v")
    monkeypatch.setenv("CC_I18N_PROXY_HOME", str(home))
    monkeypatch.setenv("CC_I18N_PROXY_AUDIT_DIR", str(home / "audit"))
    monkeypatch.setenv("CC_I18N_PROXY_EMIT_DIR", str(home / "emit"))
    monkeypatch.setenv("CC_I18N_RENDER_BASE_PATH", "/translate")
    monkeypatch.setenv("CC_I18N_RENDER_TOKEN", "render-secret-xyz")

    import scripts.render_server as rs
    importlib.reload(rs)
    try:
        client = TestClient(rs.app)
        # /health exempt from auth
        assert client.get("/health").status_code == 200
        # Unauthenticated rejected
        assert client.get("/").status_code == 401
        assert client.get("/api/active").status_code == 401
        # Query token redirects cleanly and sets HttpOnly cookie
        r_login = client.get("/?token=render-secret-xyz", follow_redirects=False)
        assert r_login.status_code == 302
        assert r_login.headers["location"] == "/translate/"
        assert "cc_i18n_token=render-secret-xyz" in r_login.headers.get("set-cookie", "")
        # Authenticated via header works and uses BASE_PATH + zh-CN
        r_idx = client.get("/", headers={"x-render-token": "render-secret-xyz"})
        assert r_idx.status_code == 200
        assert '<html lang="zh-CN">' in r_idx.text
        assert 'href="/translate/sess1234"' in r_idx.text
        assert 'PingFang SC' in r_idx.text

        r_det = client.get("/W1/sess1234", headers={"x-render-token": "render-secret-xyz"})
        assert r_det.status_code == 200
        assert 'const BASE_PATH = "/translate";' in r_det.text
        assert '<html lang="zh-CN">' in r_det.text
        assert "重试" in r_det.text
        assert "重試" not in r_det.text

        # 容错粘贴 `CC_I18N_RENDER_TOKEN=` 前缀与错令牌错误提示
        r_prefixed = client.get("/?token=CC_I18N_RENDER_TOKEN=render-secret-xyz", follow_redirects=False)
        assert r_prefixed.status_code == 302
        r_bad = client.get("/?token=wrong-token")
        assert r_bad.status_code == 401
        assert "令牌无效" in r_bad.text
    finally:
        monkeypatch.delenv("CC_I18N_RENDER_BASE_PATH", raising=False)
        monkeypatch.delenv("CC_I18N_RENDER_TOKEN", raising=False)
        importlib.reload(rs)


def test_direction_specific_system_rules():
    from cc_i18n_proxy.translator import (
        _SYSTEM_RULES,
        _SYSTEM_RULES_SYSTEM_TO_EN,
        _SYSTEM_RULES_TO_EN,
        _select_system_rules,
    )

    assert _select_system_rules("zh") == _SYSTEM_RULES
    assert _select_system_rules("en") == _SYSTEM_RULES_TO_EN
    assert _select_system_rules("en-system") == _SYSTEM_RULES_SYSTEM_TO_EN
    assert "Simplified Chinese" not in _SYSTEM_RULES_TO_EN
    assert "English" in _SYSTEM_RULES_TO_EN
    assert "English" in _SYSTEM_RULES_SYSTEM_TO_EN


def test_toggle_marker_replay_args_always_enable_and_bare_toggles():
    u = "54d86e424d39"
    bare = (
        f"[CC_I18N_PROXY:TOGGLE_THIS_SESSION:uuid={u}:workspace=ws1:workspace_name=demo]\n"
        f"PROXY_STATE: AUTO\nRENDER_PANEL: https://example.com/ws1/{u}\nUser request: \n"
    )
    with_args = (
        f"[CC_I18N_PROXY:TOGGLE_THIS_SESSION:uuid={u}:workspace=ws1:workspace_name=demo]\n"
        f"PROXY_STATE: AUTO\nRENDER_PANEL: https://example.com/ws1/{u}\nUser request: 请画一只鹈鹕\n"
    )

    # 第 1 次无参 /intl -> 开启
    out1, dec1 = scan_and_strip_markers({"messages": [{"role": "user", "content": bare}]})
    assert dec1["action"] == "enable"
    assert "PROXY_STATE: ENABLED" in out1["messages"][0]["content"]
    assert "RENDER_PANEL:" in out1["messages"][0]["content"]

    # 第 2 次带参 /intl <问题> -> 保持开启（不误关）
    out2, dec2 = scan_and_strip_markers({
        "messages": [
            {"role": "user", "content": bare},
            {"role": "assistant", "content": "ok"},
            {"role": "user", "content": with_args},
        ]
    })
    assert dec2["action"] == "enable"
    assert "PROXY_STATE: ENABLED" in out2["messages"][0]["content"]
    assert "PROXY_STATE: ENABLED" in out2["messages"][2]["content"]

    # 第 3 次无参 /intl -> 关闭并去掉 RENDER_PANEL
    out3, dec3 = scan_and_strip_markers({
        "messages": [
            {"role": "user", "content": bare},
            {"role": "assistant", "content": "ok"},
            {"role": "user", "content": with_args},
            {"role": "assistant", "content": "done"},
            {"role": "user", "content": bare},
        ]
    })
    assert dec3["action"] == "disable"
    assert "PROXY_STATE: DISABLED" in out3["messages"][4]["content"]
    assert "RENDER_PANEL:" not in out3["messages"][4]["content"]


@pytest.mark.asyncio
async def test_pipeline_translates_command_args_and_cjk_system_reminders(tmp_path):
    cache = await TranslationCache.create(tmp_path / "cache.db")
    calls: list[tuple[str, str, str]] = []

    async def _fake_translate(text: str, *, source: str, target: str) -> TranslationResult:
        calls.append((text, source, target))
        if target == "en-system":
            return TranslationResult(
                text="## Language\nRespond in clear English.",
                source_lang=source,
                target_lang=target,
            )
        return TranslationResult(
            text="Please draw a pelican riding a bicycle.",
            source_lang=source,
            target_lang=target,
        )

    translator = AsyncMock()
    translator.translate.side_effect = _fake_translate
    pipeline = TranslationPipeline(translator=translator, cache=cache)

    body = {
        "system": [
            {"type": "text", "text": "You are Claude Code.", "cache_control": {"type": "ephemeral"}},
            {"type": "text", "text": "Pure English\n\n## 语言\n必须输出简体中文。"},
        ],
        "messages": [
            {
                "role": "user",
                "content": [
                    {
                        "type": "text",
                        "text": (
                            "<system-reminder>\n"
                            "Contents of CLAUDE.md:\n\n"
                            "## Language\n"
                            "所有回答必须使用简体中文。\n"
                            "</system-reminder>"
                        ),
                        "cache_control": {"type": "ephemeral"},
                    },
                    {
                        "type": "text",
                        "text": (
                            "<command-message>intl</command-message>\n"
                            "<command-name>/intl</command-name>\n"
                            "<command-args>请用 SVG 绘制一只骑自行车的鹈鹕。</command-args>"
                        ),
                    },
                    {
                        "type": "text",
                        "text": (
                            "Base directory for this skill: C:\\skills\\intl\n"
                            "PROXY_STATE: ENABLED\n"
                            "User request: 请用 SVG 绘制一只骑自行车的鹈鹕。\n"
                        ),
                    },
                ],
            }
        ],
    }

    res = await pipeline.translate_request_body(body)
    # 1. 纯英文 system[0] 原样不动，含中文 system[1] 仅翻译中文段落
    assert res.body["system"][0] == {"type": "text", "text": "You are Claude Code.", "cache_control": {"type": "ephemeral"}}
    assert res.body["system"][1]["text"].startswith("Pure English\n\n")
    assert "Respond in clear English." in res.body["system"][1]["text"]
    assert "简体中文" not in res.body["system"][1]["text"]

    # 2. <system-reminder> 保留外层标签、英文前缀和 cache_control，中文段落经 en-system 翻译
    rem_block = res.body["messages"][0]["content"][0]
    assert rem_block["cache_control"] == {"type": "ephemeral"}
    assert rem_block["text"].startswith("<system-reminder>\nContents of CLAUDE.md:\n\n")
    assert rem_block["text"].endswith("\n</system-reminder>")
    assert "Respond in clear English." in rem_block["text"]
    assert "简体中文" not in rem_block["text"]

    # 3. <command-args> 和 User request: 均译为英文，且共享一次翻译调用（去重）
    cmd_block = res.body["messages"][0]["content"][1]["text"]
    skill_block = res.body["messages"][0]["content"][2]["text"]
    assert "<command-args>Please draw a pelican riding a bicycle.</command-args>" in cmd_block
    assert "User request: Please draw a pelican riding a bicycle.\n" in skill_block
    en_user_calls = [c for c in calls if c[2] == "en"]
    assert len(en_user_calls) == 1
    assert en_user_calls[0][0] == "请用 SVG 绘制一只骑自行车的鹈鹕。"
    await cache.close()


@respx.mock
def test_tool_continuation_turn_emits_clean_user_quote_and_strips_date_header(proxy_client):
    import time

    client, _translator, cfg = proxy_client
    u = "54d86e424d39"

    # 第一轮：/intl <问题> -> 上游只返回 tool_use（无 assistant 文本）
    respx.post("https://api.anthropic.com/v1/messages").mock(
        side_effect=[
            httpx.Response(
                200,
                json={
                    "id": "m1",
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "tool_use", "id": "tu1", "name": "Write", "input": {}}],
                    "usage": {"input_tokens": 10, "output_tokens": 20},
                },
                headers={"date": "Sat, 26 Dec 2026 16:00:00 GMT", "server": "upstream-proxy"},
            ),
            httpx.Response(
                200,
                json={
                    "id": "m2",
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "text", "text": "Generated pelican.html."}],
                    "usage": {"input_tokens": 15, "output_tokens": 30},
                },
                headers={"date": "Sat, 26 Dec 2026 16:00:05 GMT"},
            ),
        ]
    )

    user_msg_1 = {
        "role": "user",
        "content": [
            {
                "type": "text",
                "text": (
                    "<command-message>intl</command-message>\n"
                    "<command-name>/intl</command-name>\n"
                    "<command-args>请用 SVG 绘制鹈鹕</command-args>"
                ),
            },
            {
                "type": "text",
                "text": (
                    f"[CC_I18N_PROXY:TOGGLE_THIS_SESSION:uuid={u}:workspace=ws1:workspace_name=proj]\n"
                    "PROXY_STATE: AUTO\nUser request: 请用 SVG 绘制鹈鹕\n"
                ),
            },
        ],
    }

    r1 = client.post("/v1/messages", json={"model": "x", "messages": [user_msg_1]})
    assert r1.status_code == 200
    assert "server" not in {k.lower() for k in r1.headers.keys()}

    r2 = client.post(
        "/v1/messages",
        json={
            "model": "x",
            "messages": [
                user_msg_1,
                {"role": "assistant", "content": [{"type": "tool_use", "id": "tu1", "name": "Write", "input": {}}]},
                {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "tu1", "content": "ok"}]},
            ],
        },
    )
    assert r2.status_code == 200

    emit_file = cfg.emit_file_dir / f"cc-i18n-{u}.md"
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline and not emit_file.exists():
        time.sleep(0.02)
    assert emit_file.exists()
    md = emit_file.read_text(encoding="utf-8")
    assert "> 👤 请用 SVG 绘制鹈鹕" in md
    assert "Base directory" not in md
    assert "你好简体" in md

    audit_file = cfg.audit_log_dir / f"{u}.jsonl"
    assert audit_file.exists()
    rows = [json.loads(ln) for ln in audit_file.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert len(rows) == 2
    assert rows[-1]["prompt_source"] == "human"
    assert rows[-1]["user_zh"] == "请用 SVG 绘制鹈鹕"

