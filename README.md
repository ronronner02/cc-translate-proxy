# cc-translate-proxy

让 [Claude Code](https://claude.com/claude-code) 使用英文与上游 Anthropic / 网关通信、你使用**简体中文**读写与浏览的透明翻译中间层代理。

![cc-translate-proxy demo — 一段对话，两种语言](screenshots/brag-demo.gif)

## 为什么做这个

1. **Claude Code 英文对话更稳定、更省 token**：中文 prompt 的问题解决率低于英文，且同等语义下中文 token 消耗更高；中英混打容易把整段上下文拉进中文输出模式。
2. **避免模型偶发语言漂移**：让发往上游的上下文保持 100% 英文（连同含中文的 `CLAUDE.md` / `AGENTS.md` / `<system-reminder>` 规则也会按段自动改写为英文，且不动纯英文前缀以保住 Prompt Caching），同时通过侧路异步将模型回复翻译为规范**简体中文**并渲染到实时网页视图。

这个代理可以放在 Claude Code 与上游（`api.anthropic.com` 或 AxonHub 等反向代理网关）之间：
- **默认零侵入直通（passthrough）**：未启用 `/intl` 的会话直接以原始字节流式转发，不解析不改写 JSON，零延迟、不破坏 Prompt Caching。
- **启用 `/intl` 后的会话**：将用户输入的中文（含 `<command-args>`）与含中文的系统规则并发翻译为英文再真流式转发上游；上游 SSE 响应一边毫秒级边收边推流给 Claude Code，一边异步分叉翻译为简体中文写入审计日志与实时渲染页面。

## 运作方式

```text
用户输入「/intl 帮我重构这个函数」或开启后的任意中文消息
   │
   ▼
cc-translate-proxy 拦截 POST /v1/messages（及 /anthropic/v1/messages）
   ├─ 保留原始 Query String（如 ?beta=true）与安全响应头
   ├─ 确定性重放会话 marker：单独 /intl 切换开/关，带参 /intl <问题> 始终保持开启
   ├─ 按方向分层提示词：中译英 / 系统规则转英文（中和中文输出锁定）/ 英译简体中文
   ├─ 并发翻译 + SQLite WAL 持久化缓存 + 多 Provider 自动 failover
   ├─ 英文版真流式转发至上游（如 AxonHub / api.anthropic.com）
   └─ 2xx 响应流结束后异步分叉 → 翻成简体中文 → 渲染到网页视图
```

## 快速开始（本地运行）

环境要求：Python 3.12+、[`uv`](https://github.com/astral-sh/uv)。

1. 安装依赖：
   ```bash
   git clone https://github.com/ronronner02/cc-translate-proxy.git
   cd cc-translate-proxy
   uv sync
   ```

2. 配置翻译 provider 链：
   ```bash
   mkdir -p ~/.cc-i18n-proxy
   cp providers.toml.example ~/.cc-i18n-proxy/providers.toml
   ```

3. 将对应 API key 写入 `~/.cc-i18n-proxy/.env`（变量名需与 `providers.toml` 中 `api_key_env` 一致）：
   ```bash
   cat > ~/.cc-i18n-proxy/.env <<'EOF'
   FUTUREPPO_API_KEY=your-key-here
   # GEMINI_API_KEY=...
   # GROQ_API_KEY=...
   EOF
   ```

4. 启动代理与渲染服务：
   ```bash
   uv run python -m cc-i18n-proxy > /tmp/proxy.log 2>&1 &
   uv run python scripts/render_server.py > /tmp/render.log 2>&1 &
   ```

5. 配置 Claude Code 指向代理并安装 `/intl`、`/normal` 技能：
   ```bash
   export ANTHROPIC_BASE_URL=http://localhost:8080
   export ENABLE_TOOL_SEARCH=auto
   ```

## 一键安装 `/intl` 与 `/normal` 技能（跨平台多电脑通用）

仓库内置跨 Windows / macOS / Linux 的免硬编码技能（位于 `skills/intl/` 与 `skills/normal/`），在任意新电脑上执行一行命令即可安装到 `~/.claude/skills/`（无需本地部署代理，服务端网关可全设备共享）：

### Windows（PowerShell）

```powershell
irm https://raw.githubusercontent.com/ronronner02/cc-translate-proxy/main/scripts/install-skills.ps1 | iex
```

如需显式指定渲染面板地址（一般不需要，会自动根据 `ANTHROPIC_BASE_URL` 推导）：

```powershell
$env:CC_I18N_PANEL_URL='https://your-gateway.example.com/translate'; irm https://raw.githubusercontent.com/ronronner02/cc-translate-proxy/main/scripts/install-skills.ps1 | iex
```

### macOS / Linux / Git Bash

```bash
curl -fsSL https://raw.githubusercontent.com/ronronner02/cc-translate-proxy/main/scripts/install-skills.sh | bash
```

如需显式指定渲染面板地址：

```bash
curl -fsSL https://raw.githubusercontent.com/ronronner02/cc-translate-proxy/main/scripts/install-skills.sh | bash -s -- --panel-url https://your-gateway.example.com/translate
```

### 使用方式

- **开启或切换**：在 Claude Code 中输入 `/intl`（无参数时按当前会话历史在开/关之间切换）；
- **直接提问并保持开启**：输入 `/intl 你的中文问题`（带参数时始终开启或保持开启，绝不会误关）；
- **强制关闭**：随时输入 `/normal` 恢复零改写直通；
- **面板地址自动推导顺序**：`CC_I18N_PANEL_URL` 环境变量 → `~/.claude/skills/intl/config.json` → `ANTHROPIC_BASE_URL`（非本地地址自动拼 `/translate`，`localhost` 自动对应 `:9090`）→ 默认 `http://localhost:9090`。

## 反向代理中间层与 Docker 部署

项目提供生产级 `Dockerfile` 与 `docker-compose.yml`，可作为反向代理（如 Nginx）与上游网关（如 AxonHub）之间的透明中间层运行：

- **代理容器 (`cc-translate-proxy:8080`)**：仅承接 `POST /v1/messages`（及 `POST /anthropic/v1/messages`），真流式转发至 `ANTHROPIC_UPSTREAM`（如 `http://axonhub:8090`），提供 `GET /health` 健康检查，并使用 `CC_I18N_INTERNAL_TOKEN` 保护 `/v1/internal/retry`。
- **渲染容器 (`cc-translate-render:9090`)**：支持 `CC_I18N_RENDER_BASE_PATH`（如 `/translate`）子路径挂载与 `CC_I18N_RENDER_TOKEN` 访问令牌（首次通过 `?token=...` 或登录页验证后下发 `HttpOnly` Cookie，登录页支持自动容错去除 `CC_I18N_RENDER_TOKEN=` 前缀）。

## 环境变量

| 变量 | 默认值 | 说明 |
|---|---|---|
| `CC_I18N_PROXY_HOME` | `~/.cc-i18n-proxy` | 配置、缓存、audit、emit、state 根目录 |
| `CC_I18N_PROXY_HOST` | `127.0.0.1` | 代理监听地址（容器部署设 `0.0.0.0`） |
| `CC_I18N_PROXY_PORT` | `8080` | 代理监听端口 |
| `ANTHROPIC_UPSTREAM` | `https://api.anthropic.com` | 上游服务地址（如 `http://axonhub:8090`） |
| `CC_I18N_UPSTREAM_TIMEOUT` | `660` | 上游流式读取超时时间（秒） |
| `CC_I18N_INTERNAL_TOKEN` | 空 | 可选，内部 `/v1/internal/retry` 鉴权令牌 |
| `CC_I18N_INLINE_RESPONSE` | `0`（Docker 默认 `1`） | 设为 `1` 时回程直接将 assistant 正文内联翻译为简体中文返回给客户端，并持久化反向映射用于下轮无损还原原始英文 |
| `CC_I18N_FAIL_CLOSED_USER` | `0`（Docker 默认 `1`） | 设为 `1` 时若去程中译英整链失败则直接拦截并返回错误（不向 Anthropic 透传原文中文） |
| `CC_I18N_RENDER_HOST` | `127.0.0.1` | 渲染服务监听地址 |
| `CC_I18N_RENDER_PORT` | `9090` | 渲染服务监听端口 |
| `CC_I18N_PROXY_URL` | `http://localhost:8080` | 渲染服务调用代理重试接口的地址 |
| `CC_I18N_RENDER_BASE_PATH` | 空 | 挂载在反代子路径时的前缀（如 `/translate`） |
| `CC_I18N_RENDER_TOKEN` | 空 | 可选，渲染网页访问令牌（公网反代强烈建议开启） |
| `CC_I18N_PROXY_EMIT_DIR` | `$CC_I18N_PROXY_HOME/emit` | 简体中文 Markdown 输出目录 |
| `CC_I18N_PANEL_URL` | 自动推导 | 可选，客户端 `/intl` 技能输出的渲染面板根地址 |

## 测试

```bash
uv run ruff check src scripts tests
uv run pytest -v
```

## License

MIT — 见 [LICENSE](LICENSE)。
