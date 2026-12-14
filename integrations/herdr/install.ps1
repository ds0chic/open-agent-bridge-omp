# Install the Colby Herdr layer on this machine: the mods, the `colby` layout,
# this machine's bridge-alerts.json values and (with -Vps) the herdr-bridge relay.
# Needs the patched Herdr App version pinned in README; restart Herdr afterwards. Existing copies of the same mods are
# replaced and the three mods colby-side supersedes are removed (their data stays);
# everything else in ~/.config/herdr-app is left alone.
param(
    # user@host for the relay's `ssh -R` tunnel. Without it the relay is not installed.
    [string]$Vps,
    [string]$SshKey = '~/.ssh/id_herdr_vps',
    # The CCR script, when Claude must start through claude-router.
    [string]$CcrScript
)
$ErrorActionPreference = 'Stop'

$here = $PSScriptRoot
$cli = (Resolve-Path (Join-Path $here '..\..\dist\bin\oab.exe')).Path
$server = (Resolve-Path (Join-Path $here '..\..\dist\bin\oab-server.exe')).Path
$appHome = Join-Path $HOME '.config\herdr-app'
New-Item -ItemType Directory -Force (Join-Path $appHome 'mods'), (Join-Path $appHome 'layouts') | Out-Null

foreach ($mod in Get-ChildItem (Join-Path $here 'mods') -Directory) {
    $target = Join-Path $appHome "mods\$($mod.Name)"
    if (Test-Path $target) { Remove-Item -Recurse -Force $target }
    Copy-Item -Recurse $mod.FullName $target
    Write-Output "mod $($mod.Name)"
}
foreach ($name in 'colby-agents', 'colby-spaces', 'colby-workspace-status') {
    $target = Join-Path $appHome "mods\$name"
    if (Test-Path $target) { Remove-Item -Recurse -Force -LiteralPath $target }
}
Copy-Item (Join-Path $here 'layouts\colby.json') (Join-Path $appHome 'layouts\colby.json') -Force

# Machine values for colby-side/bridge. Keys already in the file stay.
$alertsPath = Join-Path $appHome 'bridge-alerts.json'
$alerts = if (Test-Path $alertsPath) { Get-Content -Raw $alertsPath | ConvertFrom-Json -AsHashtable } else { @{} }
if (-not $alerts.ContainsKey('terminalSocket')) {
    $alerts.terminalSocket = "\\.\pipe\herdr-core-$env:USERNAME-default.sock"
}
if (-not $alerts.ContainsKey('launchers')) {
    $claude = if ($CcrScript) { @('pwsh', '-NoProfile', '-File', $CcrScript, 'code') } else { @('ccr', 'code') }
    $alerts.launchers = [ordered]@{
        omp    = [ordered]@{ argv = @('omp'); system = '--append-system-prompt'; prompt = $true }
        claude = [ordered]@{ argv = $claude; system = '--append-system-prompt'; prompt = $true }
        codex  = [ordered]@{ argv = @($cli, 'wrap', 'codex') }
    }
}
$alerts | ConvertTo-Json -Depth 6 | Set-Content -Encoding utf8 $alertsPath
Write-Output "bridge-alerts.json: $alertsPath"

if ($Vps) {
    $bridge = Join-Path $HOME 'herdr-bridge'
    New-Item -ItemType Directory -Force $bridge | Out-Null
    Copy-Item (Join-Path $here 'herdr-bridge\*.py') $bridge -Force
    [ordered]@{ vps = $Vps; key = $SshKey; oab = $server } | ConvertTo-Json | Set-Content -Encoding utf8 (Join-Path $bridge 'relay.json')
    Write-Output "relay: $bridge (relay.json -> $Vps)"
}
Write-Output 'Done. Restart Herdr and pick the colby layout.'
