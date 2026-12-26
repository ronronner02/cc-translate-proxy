---
name: intl
description: Toggle cc-translate-proxy Simplified Chinese translation mode on or off for the current Claude Code session (providing arguments always enables it).
disable-model-invocation: true
---

!`node -e "require(require('path').join(require('os').homedir(),'.claude','skills','intl','toggle.js')).run(process.argv[1],process.argv[2])" auto '${CLAUDE_SESSION_ID}'`

The translation proxy signal above has already been processed by the proxy.
- When `PROXY_STATE: ENABLED`, reply in clear, natural English for this session (the proxy translates your responses to Simplified Chinese for the user).
- If the User request below is empty: reply in one brief sentence confirming whether translation mode is now ENABLED (include the `RENDER_PANEL` URL) or DISABLED (zero-rewrite passthrough restored). Do not call any tools or read any files.
- If the User request below is non-empty: answer it directly.

User request: $ARGUMENTS
