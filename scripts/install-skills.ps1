param(
    [string]$PanelUrl = "",
    [string]$ClaudeDir = "",
    [string]$RepoRawBase = ""
)

$ErrorActionPreference = "Stop"

if (-not $PanelUrl) { $PanelUrl = $env:CC_I18N_PANEL_URL }
if (-not $ClaudeDir) {
    if ($env:CLAUDE_CONFIG_DIR) {
        $ClaudeDir = $env:CLAUDE_CONFIG_DIR
    } else {
        $ClaudeDir = Join-Path $HOME ".claude"
    }
}
if (-not $RepoRawBase) {
    if ($env:CC_I18N_REPO_RAW_BASE) {
        $RepoRawBase = $env:CC_I18N_REPO_RAW_BASE
    } else {
        $RepoRawBase = "https://raw.githubusercontent.com/ronronner02/cc-translate-proxy/main"
    }
}

$utf8NoBom = New-Object System.Text.UTF8Encoding($false)
$intlDir = Join-Path $ClaudeDir "skills\intl"
$normalDir = Join-Path $ClaudeDir "skills\normal"
New-Item -ItemType Directory -Path $intlDir -Force | Out-Null
New-Item -ItemType Directory -Path $normalDir -Force | Out-Null

$scriptRoot = $PSScriptRoot

function Install-SkillFile {
    param(
        [string]$RelPath,
        [string]$DestPath
    )
    if ($scriptRoot) {
        $localSrc = Join-Path (Split-Path -Parent $scriptRoot) ($RelPath -replace "/", "\")
        if (Test-Path -LiteralPath $localSrc) {
            $content = [System.IO.File]::ReadAllText($localSrc, [System.Text.Encoding]::UTF8)
            [System.IO.File]::WriteAllText($DestPath, $content, $utf8NoBom)
            return
        }
    }
    $url = "$($RepoRawBase.TrimEnd('/'))/$RelPath"
    $resp = Invoke-WebRequest -Uri $url -UseBasicParsing
    [System.IO.File]::WriteAllText($DestPath, $resp.Content, $utf8NoBom)
}

Install-SkillFile -RelPath "skills/intl/SKILL.md" -DestPath (Join-Path $intlDir "SKILL.md")
Install-SkillFile -RelPath "skills/intl/toggle.js" -DestPath (Join-Path $intlDir "toggle.js")
Install-SkillFile -RelPath "skills/normal/SKILL.md" -DestPath (Join-Path $normalDir "SKILL.md")

if ($PanelUrl -and $PanelUrl.Trim().Length -gt 0) {
    $cleanPanel = $PanelUrl.Trim().TrimEnd("/")
    $cfgJson = (@{ panelBase = $cleanPanel } | ConvertTo-Json -Depth 2) + "`n"
    [System.IO.File]::WriteAllText((Join-Path $intlDir "config.json"), $cfgJson, $utf8NoBom)
    Write-Host "已写入面板地址: $cleanPanel ($(Join-Path $intlDir 'config.json'))"
}

Write-Host "已安装 /intl 与 /normal 技能到: $(Join-Path $ClaudeDir 'skills')"
$nodeCmd = Get-Command node -ErrorAction SilentlyContinue
if ($nodeCmd) {
    Write-Host "自检输出:"
    & node -e "require(require('path').join(process.argv[1],'skills','intl','toggle.js')).run('auto','install-check')" $ClaudeDir
} else {
    Write-Warning "未检测到 node，请确认已安装 Node.js。"
}
