---
name: normal
description: Force-disable cc-translate-proxy translation mode and restore zero-rewrite passthrough for the current Claude Code session.
disable-model-invocation: true
---

!`node -e "require(require('path').join(require('os').homedir(),'.claude','skills','intl','toggle.js')).run(process.argv[1],process.argv[2])" off '${CLAUDE_SESSION_ID}'`

The translation proxy disable signal above has already been injected into this request.
- If the User request below is empty: reply in one brief sentence confirming that translation mode is DISABLED and passthrough is restored. Do not call any tools or read any files.
- If the User request below is non-empty: answer it directly.

User request: $ARGUMENTS
