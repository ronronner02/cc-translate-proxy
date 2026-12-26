"""Unit tests for prompt split + Simplified Chinese persona + legacy fallback."""
from cc_i18n_proxy.translator import (
    _LANG_NAMES,
    _SYSTEM_RULES,
    _USER_TEMPLATE,
    _concat_for_legacy_role,
)


def test_lang_names_default_zh_is_simplified_chinese():
    assert _LANG_NAMES["zh"] == "Simplified Chinese"
    assert _LANG_NAMES["zh-Hans"] == "Simplified Chinese"
    assert _LANG_NAMES["zh-Hant"] == "Traditional Chinese"


def test_system_rules_mentions_simplified_chinese_persona():
    """Sanity check the persona prompt includes key Simplified Chinese directives."""
    rules = _SYSTEM_RULES.lower()
    assert "simplified chinese" in rules or "简体中文" in _SYSTEM_RULES
    assert "taiwan developer" not in rules
    assert "anti-tofu-spangenese" in rules
    assert "keep english" in rules
    assert "translate" in rules


def test_system_rules_includes_known_anchor_terms():
    """Persona heuristic mentions key anchor terms (token, prompt, etc.)."""
    text = _SYSTEM_RULES
    for term in ("token", "prompt", "API", "hook"):
        assert term in text, f"missing anchor term '{term}' in system rules"


def test_user_template_substitutes_variables():
    """User template renders source_name / target_name / text correctly."""
    rendered = _USER_TEMPLATE.format(
        source_name="English",
        target_name="Simplified Chinese",
        text="Hello world",
    )
    assert "English" in rendered
    assert "Simplified Chinese" in rendered
    assert "Hello world" in rendered
    assert "{" not in rendered or "}" not in rendered


def test_concat_for_legacy_role_joins_with_double_newline():
    """Fallback concatenation must keep system + user separable for LLMs."""
    out = _concat_for_legacy_role("RULES", "USER INPUT")
    assert out == "RULES\n\nUSER INPUT"


def test_concat_for_legacy_role_preserves_content_unchanged():
    """No mutation of either input."""
    sys_text = "system text\nwith newline"
    usr_text = "user text"
    out = _concat_for_legacy_role(sys_text, usr_text)
    assert sys_text in out
    assert usr_text in out


def test_concat_legacy_then_split_recovers_original():
    """Sanity: round-trip via split mirrors the concat boundary."""
    sys_text = "System rules content"
    usr_text = "User input content"
    combined = _concat_for_legacy_role(sys_text, usr_text)
    parts = combined.split("\n\n", 1)
    assert parts[0] == sys_text
    assert parts[1] == usr_text
