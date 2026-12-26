"use strict";

const crypto = require("crypto");
const fs = require("fs");
const os = require("os");
const path = require("path");

function sha256Hex(input, len) {
  return crypto.createHash("sha256").update(String(input), "utf8").digest("hex").slice(0, len);
}

function sanitizeWorkspaceName(name) {
  const cleaned = String(name || "")
    .replace(/[\]\r\n\t]+/g, " ")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, 64);
  return cleaned || "default";
}

function readJsonSafe(filePath) {
  try {
    const parsed = JSON.parse(fs.readFileSync(filePath, "utf8"));
    return parsed && typeof parsed === "object" ? parsed : null;
  } catch {
    return null;
  }
}

function derivePanelFromBaseUrl(rawUrl) {
  const cleaned = String(rawUrl || "").trim().replace(/\/+$/, "");
  if (!cleaned) return "";
  try {
    const u = new URL(cleaned);
    const host = u.hostname.toLowerCase();
    // 本地直连代理 (如 http://localhost:8080) 默认对应本地渲染服务 9090
    if (host === "localhost" || host === "127.0.0.1" || host === "::1") {
      return `${u.protocol}//${u.hostname}:9090`;
    }
    if (host === "api.anthropic.com") {
      return "";
    }
    // 反向代理网关场景默认挂载在 /translate 子路径
    const base = `${u.origin}${u.pathname.replace(/\/+$/, "")}`;
    return base.endsWith("/translate") ? base : `${base}/translate`;
  } catch {
    return "";
  }
}

function resolvePanelBase() {
  const envPanel = String(process.env.CC_I18N_PANEL_URL || "").trim().replace(/\/+$/, "");
  if (envPanel) return envPanel;

  const localCfg = readJsonSafe(path.join(__dirname, "config.json"));
  if (localCfg && typeof localCfg.panelBase === "string" && localCfg.panelBase.trim()) {
    return localCfg.panelBase.trim().replace(/\/+$/, "");
  }

  const settings = readJsonSafe(path.join(os.homedir(), ".claude", "settings.json"));
  const settingsEnv = settings && settings.env && typeof settings.env === "object" ? settings.env : {};

  if (typeof settingsEnv.CC_I18N_PANEL_URL === "string" && settingsEnv.CC_I18N_PANEL_URL.trim()) {
    return settingsEnv.CC_I18N_PANEL_URL.trim().replace(/\/+$/, "");
  }

  const fromEnvBase = derivePanelFromBaseUrl(process.env.ANTHROPIC_BASE_URL);
  if (fromEnvBase) return fromEnvBase;

  const fromSettingsBase = derivePanelFromBaseUrl(settingsEnv.ANTHROPIC_BASE_URL);
  if (fromSettingsBase) return fromSettingsBase;

  return "http://localhost:9090";
}

function run(rawMode, rawSessionArg) {
  const mode = String(rawMode || "auto").trim().toLowerCase();
  const rawSession = String(rawSessionArg || "").trim();
  const cwd = process.cwd();

  const hasValidSession =
    rawSession.length > 0 &&
    !rawSession.includes("${") &&
    !rawSession.includes("CLAUDE_SESSION_ID");

  const sessionKey = hasValidSession ? `sid:${rawSession}` : `cwd:${cwd.toLowerCase()}`;
  const uuid = sha256Hex(sessionKey, 12);
  const wsId = sha256Hex(cwd.toLowerCase(), 10);
  const wsName = sanitizeWorkspaceName(path.basename(cwd));
  const panelBase = resolvePanelBase();

  if (mode === "off" || mode === "disable") {
    process.stdout.write(
      `[CC_I18N_PROXY:DISABLE_THIS_SESSION:uuid=${uuid}]\n` +
        `PROXY_STATE: DISABLED\n` +
        `SESSION_ID: ${uuid}\n`
    );
    return;
  }

  if (mode === "on" || mode === "enable") {
    process.stdout.write(
      `[CC_I18N_PROXY:ENABLE_THIS_SESSION:uuid=${uuid}:workspace=${wsId}:workspace_name=${wsName}]\n` +
        `PROXY_STATE: ENABLED\n` +
        `SESSION_ID: ${uuid}\n` +
        `WORKSPACE: ${wsName} (${wsId})\n` +
        `RENDER_PANEL: ${panelBase}/${wsId}/${uuid}\n`
    );
    return;
  }

  // 默认 auto / toggle：由服务端按会话历史确定性重放（无参数切换开关，带参数始终保持开启），
  // 避免本地状态文件与服务端不同步或二次带参 /intl 误关闭的问题。
  process.stdout.write(
    `[CC_I18N_PROXY:TOGGLE_THIS_SESSION:uuid=${uuid}:workspace=${wsId}:workspace_name=${wsName}]\n` +
      `PROXY_STATE: AUTO\n` +
      `SESSION_ID: ${uuid}\n` +
      `WORKSPACE: ${wsName} (${wsId})\n` +
      `RENDER_PANEL: ${panelBase}/${wsId}/${uuid}\n`
  );
}

module.exports = { run, resolvePanelBase, derivePanelFromBaseUrl };

if (require.main === module) {
  run(process.argv[2], process.argv[3]);
}
