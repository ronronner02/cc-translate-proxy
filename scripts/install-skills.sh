#!/usr/bin/env bash
set -euo pipefail

REPO_RAW_BASE="${CC_I18N_REPO_RAW_BASE:-https://raw.githubusercontent.com/ronronner02/cc-translate-proxy/main}"
CLAUDE_DIR="${CLAUDE_CONFIG_DIR:-$HOME/.claude}"
PANEL_URL="${CC_I18N_PANEL_URL:-}"

while [ $# -gt 0 ]; do
  case "$1" in
    --panel-url)
      PANEL_URL="${2:-}"
      shift 2
      ;;
    --claude-dir)
      CLAUDE_DIR="${2:-}"
      shift 2
      ;;
    -h|--help)
      cat <<'USAGE'
用法: install-skills.sh [--panel-url <URL>] [--claude-dir <DIR>]

将 cc-translate-proxy 的 /intl 与 /normal 技能安装到 Claude Code 技能目录。
未指定 --panel-url 时，运行期会自动从 ANTHROPIC_BASE_URL 推导渲染面板地址。
USAGE
      exit 0
      ;;
    *)
      echo "未知参数: $1" >&2
      exit 1
      ;;
  esac
done

INTL_DIR="$CLAUDE_DIR/skills/intl"
NORMAL_DIR="$CLAUDE_DIR/skills/normal"
mkdir -p "$INTL_DIR" "$NORMAL_DIR"

SCRIPT_DIR=""
if [ -n "${BASH_SOURCE[0]:-}" ] && [ -f "${BASH_SOURCE[0]}" ]; then
  SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
fi

install_file() {
  local rel="$1"
  local dst="$2"
  if [ -n "$SCRIPT_DIR" ] && [ -f "$SCRIPT_DIR/../$rel" ]; then
    cp "$SCRIPT_DIR/../$rel" "$dst"
  else
    curl -fsSL "$REPO_RAW_BASE/$rel" -o "$dst"
  fi
}

install_file "skills/intl/SKILL.md" "$INTL_DIR/SKILL.md"
install_file "skills/intl/toggle.js" "$INTL_DIR/toggle.js"
install_file "skills/normal/SKILL.md" "$NORMAL_DIR/SKILL.md"

if [ -n "$PANEL_URL" ]; then
  CLEAN_PANEL="${PANEL_URL%/}"
  if command -v node >/dev/null 2>&1; then
    node -e "const fs=require('fs');fs.writeFileSync(process.argv[1],JSON.stringify({panelBase:process.argv[2]},null,2)+'\n','utf8');" \
      "$INTL_DIR/config.json" "$CLEAN_PANEL"
  else
    printf '{\n  "panelBase": "%s"\n}\n' "$CLEAN_PANEL" > "$INTL_DIR/config.json"
  fi
  echo "已写入面板地址: $CLEAN_PANEL ($INTL_DIR/config.json)"
fi

echo "已安装 /intl 与 /normal 技能到: $CLAUDE_DIR/skills/"
if command -v node >/dev/null 2>&1; then
  echo "自检输出:"
  node -e "require(require('path').join(process.argv[1],'skills','intl','toggle.js')).run('auto','install-check')" "$CLAUDE_DIR"
else
  echo "提示: 未检测到 node，请先安装 Node.js（Claude Code 运行环境已自带或依赖 Node.js）。" >&2
fi
