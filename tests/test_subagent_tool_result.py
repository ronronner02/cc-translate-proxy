"""Tests for targeted multi-agent tool_result translation and T3 Code header preservation."""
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
from cc_i18n_proxy.server import build_app
from cc_i18n_proxy.translator import (
    NamedAdapter,
    RateLimitError,
    TranslationResult,
    TranslatorChain,
)


@pytest.mark.asyncio
async def test_task_status_json_tool_result_translates_prose_only_and_keeps_ids_and_links(tmp_path):
    cache = await TranslationCache.create(tmp_path / "cache.db")
    calls: list[str] = []

    async def _fake(text: str, *, source: str, target: str) -> TranslationResult:
        calls.append(text)
        return TranslationResult(text="Track A tests passed: 35 passed.", source_lang=source, target_lang=target)

    translator = AsyncMock()
    translator.translate.side_effect = _fake
    pipeline = TranslationPipeline(translator=translator, cache=cache)

    link_val = "[审阅 Track A](t3-thread://v2/ws1/thread-123)"
    task_status_payload = {
        "taskId": "node:delegated-task:abc",
        "childThreadId": "thread:abc",
        "link": link_val,
        "status": "completed",
        "workState": "result_available",
        "summary": "Track A 的新增重置测试已通过：35 passed。",
        "latestTerminalSummary": "Track A 的新增重置测试已通过：35 passed。",
        "next": "Continue with integration.",
    }
    body = {
        "messages": [
            {
                "role": "assistant",
                "content": [
                    {
                        "type": "tool_use",
                        "id": "toolu_ts1",
                        "name": "mcp__t3-code__task_status",
                        "input": {"taskId": "node:delegated-task:abc"},
                    }
                ],
            },
            {
                "role": "user",
                "content": [
                    {
                        "type": "tool_result",
                        "tool_use_id": "toolu_ts1",
                        "content": json.dumps(task_status_payload, ensure_ascii=False),
                        "cache_control": {"type": "ephemeral"},
                    }
                ],
            },
        ]
    }

    res = await pipeline.translate_request_body(body)
    tr_block = res.body["messages"][1]["content"][0]
    assert tr_block["cache_control"] == {"type": "ephemeral"}
    parsed = json.loads(tr_block["content"])
    assert parsed["summary"] == "Track A tests passed: 35 passed."
    assert parsed["latestTerminalSummary"] == "Track A tests passed: 35 passed."
    assert parsed["taskId"] == "node:delegated-task:abc"
    assert parsed["link"] == link_val
    assert parsed["status"] == "completed"
    assert parsed["next"] == "Continue with integration."
    # 两处相同中文摘要共享一次翻译调用
    assert len(calls) == 1

    # 二次发送完全命中缓存（0 次新 API 调用）
    calls.clear()
    res2 = await pipeline.translate_request_body(body)
    assert len(calls) == 0
    assert json.loads(res2.body["messages"][1]["content"][0]["content"]) == parsed
    await cache.close()


@pytest.mark.asyncio
async def test_deferred_tool_call_t3_thread_read_translates_messages_skips_file_change_and_keeps_code_tools_untouched(tmp_path):
    cache = await TranslationCache.create(tmp_path / "cache.db")

    async def _fake(text: str, *, source: str, target: str) -> TranslationResult:
        return TranslationResult(text=f"EN({text})", source_lang=source, target_lang=target)

    translator = AsyncMock()
    translator.translate.side_effect = _fake
    pipeline = TranslationPipeline(translator=translator, cache=cache)

    thread_read_inner = {
        "thread": {
            "threadId": "thread-99",
            "title": "子任务标题",
            "link": "[子任务标题](t3-thread://v2/x/thread-99)",
        },
        "items": [
            {"type": "assistant_message", "text": "回归测试全部通过。"},
            {"type": "file_change", "text": "File diff: // 中文代码注释不能改"},
            {"type": "command_execution", "text": "$ echo 中文命令输出不能改", "commandOutput": "中文命令输出"},
        ],
    }
    wrapped_output = json.dumps({"output": json.dumps(thread_read_inner, ensure_ascii=False)}, ensure_ascii=False)

    body = {
        "messages": [
            {
                "role": "assistant",
                "content": [
                    {
                        "type": "tool_use",
                        "id": "toolu_tc1",
                        "name": "mcp__t3-code__tool_call",
                        "input": {"name": "t3_thread_read", "arguments": {"threadId": "thread-99"}},
                    },
                    {
                        "type": "tool_use",
                        "id": "toolu_read1",
                        "name": "Read",
                        "input": {"file_path": "README.md"},
                    },
                    {
                        "type": "tool_use",
                        "id": "toolu_bash1",
                        "name": "Bash",
                        "input": {"command": "git status"},
                    },
                ],
            },
            {
                "role": "user",
                "content": [
                    {
                        "type": "tool_result",
                        "tool_use_id": "toolu_tc1",
                        "content": [{"type": "text", "text": wrapped_output}],
                    },
                    {
                        "type": "tool_result",
                        "tool_use_id": "toolu_read1",
                        "content": "这是源代码里的中文注释，绝对不能翻译！",
                    },
                    {
                        "type": "tool_result",
                        "tool_use_id": "toolu_bash1",
                        "content": "终端输出：测试通过",
                    },
                ],
            },
        ]
    }

    res = await pipeline.translate_request_body(body)
    user_blocks = res.body["messages"][1]["content"]

    # 1. Read / Bash 的 tool_result 必须字节级原样不动
    assert user_blocks[1]["content"] == "这是源代码里的中文注释，绝对不能翻译！"
    assert user_blocks[2]["content"] == "终端输出：测试通过"

    # 2. deferred tool_call(t3_thread_read) 解包后仅翻译自然语言，保留 link 和 file_change/command_execution
    outer = json.loads(user_blocks[0]["content"][0]["text"])
    inner = json.loads(outer["output"])
    assert inner["thread"]["title"] == "EN(子任务标题)"
    assert inner["thread"]["link"] == "[子任务标题](t3-thread://v2/x/thread-99)"
    assert inner["items"][0]["text"] == "EN(回归测试全部通过。)"
    assert inner["items"][1]["text"] == "File diff: // 中文代码注释不能改"
    assert inner["items"][2]["text"] == "$ echo 中文命令输出不能改"
    await cache.close()


@pytest.mark.asyncio
async def test_native_agent_plain_text_tool_result_preserves_code_fences_and_english(tmp_path):
    cache = await TranslationCache.create(tmp_path / "cache.db")
    calls: list[str] = []

    async def _fake(text: str, *, source: str, target: str) -> TranslationResult:
        calls.append(text)
        return TranslationResult(text="Patch generated successfully.", source_lang=source, target_lang=target)

    translator = AsyncMock()
    translator.translate.side_effect = _fake
    pipeline = TranslationPipeline(translator=translator, cache=cache)

    agent_reply = (
        "Pure English header.\n\n"
        "补丁已成功生成。\n\n"
        "```python\n"
        "print('hello')\n"
        "```"
    )
    body = {
        "messages": [
            {"role": "assistant", "content": [{"type": "tool_use", "id": "tu_a1", "name": "Agent", "input": {}}]},
            {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "tu_a1", "content": agent_reply}]},
        ]
    }
    res = await pipeline.translate_request_body(body)
    out = res.body["messages"][1]["content"][0]["content"]
    assert out.startswith("Pure English header.\n\nPatch generated successfully.\n\n```python\nprint('hello')\n```")
    assert calls == ["补丁已成功生成。"]
    await cache.close()


@pytest.mark.asyncio
async def test_t3_code_agent_wakeup_header_preserved_verbatim(tmp_path):
    cache = await TranslationCache.create(tmp_path / "cache.db")
    calls: list[str] = []

    async def _fake(text: str, *, source: str, target: str) -> TranslationResult:
        calls.append(text)
        return TranslationResult(text="Track A targeted tests passed: 35 passed.", source_lang=source, target_lang=target)

    translator = AsyncMock()
    translator.translate.side_effect = _fake
    pipeline = TranslationPipeline(translator=translator, cache=cache)

    header = '[T3 Code: the agent in T3 thread "thread:delegated-task:abc" sent this message, not the user.]\n\n'
    body_zh = "Track A 的新增重置测试已通过：35 passed。"
    res = await pipeline.translate_request_body({"messages": [{"role": "user", "content": header + body_zh}]})

    assert res.body["messages"][0]["content"] == header + "Track A targeted tests passed: 35 passed."
    assert calls == [body_zh]
    await cache.close()


@respx.mock
@pytest.mark.asyncio
async def test_fail_closed_blocks_when_subagent_tool_result_translation_fails(tmp_path, monkeypatch):
    monkeypatch.setenv("CC_I18N_PROXY_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("CC_I18N_PROXY_EMIT_DIR", str(tmp_path / "emit"))
    monkeypatch.setenv("CC_I18N_INLINE_RESPONSE", "1")
    monkeypatch.setenv("CC_I18N_FAIL_CLOSED_USER", "1")
    cfg = Config.from_env()
    cache = await TranslationCache.create(cfg.cache_db_path)

    adapter = AsyncMock()
    adapter.translate.side_effect = RateLimitError("429")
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

    upstream = respx.post("https://api.anthropic.com/v1/messages").mock(
        return_value=httpx.Response(200, json={"id": "never", "content": []})
    )

    with TestClient(app) as client:
        resp = client.post(
            "/v1/messages",
            json={
                "model": "claude-opus-5-6",
                "messages": [
                    {"role": "user", "content": "[CC_I18N_PROXY:ENABLE_THIS_SESSION:uuid=112233445566]Start"},
                    {"role": "assistant", "content": [{"type": "tool_use", "id": "tu1", "name": "Agent", "input": {}}]},
                    {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "tu1", "content": "子智能体中文汇报"}]},
                ],
            },
        )
        assert resp.status_code == 503
        assert upstream.call_count == 0
    await cache.close()
