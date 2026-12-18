# Install only the Herdr integration. No backend, client or relay is started.
[CmdletBinding()]
param(
    [string]$Vps,
    [string]$SshKey = '~/.ssh/id_herdr_vps',
    [string]$CcrScript,
    [Alias('Port')][ValidateRange(1,65535)][int]$OabPort,
    [Alias('Profile')][string]$OabProfile,
    [string]$InstallHome = $HOME,
    [string]$BinDir
)
$ErrorActionPreference = 'Stop'

# Windows PowerShell 5.1 has no JSON dictionary switch. Retain nested objects,
# arrays and unknown properties; only edit the explicitly managed top-level keys.
function Read-Config([string]$Path) {
    $values = [ordered]@{}
    if (Test-Path -LiteralPath $Path) {
        $raw = [IO.File]::ReadAllText($Path)
        if (!$raw.TrimStart().StartsWith('{')) { throw "Expected a JSON object: $Path" }
        $config = ConvertFrom-Json -InputObject $raw
        foreach ($p in $config.PSObject.Properties) { $values[$p.Name] = $p.Value }
    }
    return $values
}

function Save-Config([string]$Path, $Values) {
    $json = ConvertTo-Json -InputObject $Values -Depth 100
    [IO.File]::WriteAllText($Path, $json + [Environment]::NewLine, [Text.UTF8Encoding]::new($false))
}

$here = $PSScriptRoot
if (!$BinDir) { $BinDir = Join-Path $here '..\..\dist\bin' }
$cli = (Resolve-Path -LiteralPath (Join-Path $BinDir 'oab.exe')).Path
$server = (Resolve-Path -LiteralPath (Join-Path $BinDir 'oab-server.exe')).Path
$appHome = Join-Path $InstallHome '.config\herdr-app'
$bridge = Join-Path $InstallHome 'herdr-bridge'
$alertsPath = Join-Path $appHome 'bridge-alerts.json'
$relayPath = Join-Path $bridge 'relay.json'
$alerts = Read-Config $alertsPath
$relay = [ordered]@{}
if ($Vps) { $relay = Read-Config $relayPath }

# A custom profile must never silently fall through to the default Hub.
foreach ($cfg in @($alerts, $relay)) {
    if (!$PSBoundParameters.ContainsKey('OabProfile') -and $cfg.Contains('profile') -and $cfg.profile -isnot [string]) {
        throw 'Invalid saved profile. Specify -OabProfile.'
    }
    foreach ($key in @('oabPort','port')) {
        if (!$PSBoundParameters.ContainsKey('OabPort') -and $cfg.Contains($key) -and
            $cfg[$key] -isnot [int] -and $cfg[$key] -isnot [long]) {
            throw 'Invalid saved OAB port. Specify -OabPort.'
        }
    }
}
if (!$PSBoundParameters.ContainsKey('OabProfile')) {
    $profiles = @(@($alerts.profile, $relay.profile) | Where-Object { $null -ne $_ } | ForEach-Object { $_.ToLowerInvariant() } | Select-Object -Unique)
    if ($profiles.Count -gt 1) { throw 'Conflicting profiles. Specify -OabProfile.' }
    $OabProfile = if ($profiles.Count) { $profiles[0] } else { 'default' }
}
if ($OabProfile -cnotmatch '^[a-zA-Z0-9_-]{1,32}\z' -or $OabProfile -match '^(con|prn|aux|nul|(?:com|lpt)[1-9])$') { throw 'Invalid OAB profile.' }
$OabProfile = $OabProfile.ToLowerInvariant()
if (!$PSBoundParameters.ContainsKey('OabPort')) {
    if ($OabProfile -ne 'default' -and $OabProfile -ne $alerts.profile -and $OabProfile -ne $relay.profile) {
        throw 'Specify -OabPort when selecting a new non-default profile.'
    }
    $ports = @(@($alerts.oabPort, $alerts.port, $relay.oabPort, $relay.port) | Where-Object { $null -ne $_ } | Select-Object -Unique)
    if ($ports.Count -gt 1) { throw 'Conflicting OAB ports. Specify -OabPort.' }
    if (!$ports.Count -and $OabProfile -ne 'default') { throw 'Specify -OabPort for a non-default profile.' }
    $OabPort = if ($ports.Count) { $ports[0] } else { 4999 }
}
if ($OabPort -lt 1 -or $OabPort -gt 65535) { throw 'Invalid OAB port.' }
$alerts.oabPort = $OabPort
$alerts.profile = $OabProfile
if ($alerts.Contains('port')) { $alerts.port = $OabPort }
if (!$alerts.Contains('terminalSocket')) {
    $alerts.terminalSocket = "\\.\pipe\herdr-core-$env:USERNAME-default.sock"
}
$codex = [ordered]@{ argv = @($cli, 'wrap', 'codex'); prompt = $true }
if (!$alerts.Contains('launchers')) {
    $claude = if ($CcrScript) { @('pwsh', '-NoProfile', '-File', $CcrScript, 'code') } else { @('ccr', 'code') }
    $alerts.launchers = [ordered]@{
        omp    = [ordered]@{ argv = @('omp'); system = '--append-system-prompt'; prompt = $true }
        claude = [ordered]@{ argv = $claude; system = '--append-system-prompt'; prompt = $true }
        codex  = $codex
    }
} else {
    # Only repair the old generated short launcher; leave custom commands alone.
    $old = $alerts.launchers.codex
    if (!$old) {
        $alerts.launchers | Add-Member -NotePropertyName codex -NotePropertyValue $codex -Force
    } elseif (@($old.PSObject.Properties).Count -eq 1 -and $old.argv.Count -eq 3 -and
              ($old.argv[0] -eq $cli -or $old.argv[0] -eq 'oab') -and
              (($old.argv[1] -eq 'wrap' -and $old.argv[2] -eq 'codex') -or
               ($old.argv[1] -eq 'codex' -and $old.argv[2] -eq 'start'))) {
        $alerts.launchers.codex = $codex
    }
}

New-Item -ItemType Directory -Force (Join-Path $appHome 'mods'), (Join-Path $appHome 'layouts') | Out-Null
foreach ($mod in Get-ChildItem -LiteralPath (Join-Path $here 'mods') -Directory) {
    $target = Join-Path $appHome "mods\$($mod.Name)"
    if (Test-Path -LiteralPath $target) { Remove-Item -Recurse -Force -LiteralPath $target }
    Copy-Item -Recurse -LiteralPath $mod.FullName -Destination $target
    Write-Output "mod $($mod.Name)"
}
foreach ($name in 'colby-agents', 'colby-spaces', 'colby-workspace-status') {
    $target = Join-Path $appHome "mods\$name"
    if (Test-Path -LiteralPath $target) { Remove-Item -Recurse -Force -LiteralPath $target }
}
Copy-Item -LiteralPath (Join-Path $here 'layouts\colby.json') -Destination (Join-Path $appHome 'layouts\colby.json') -Force
Save-Config $alertsPath $alerts
Write-Output "bridge-alerts.json: $alertsPath"

if ($Vps) {
    New-Item -ItemType Directory -Force $bridge | Out-Null
    foreach ($name in 'relay.py', 'bridge.py', 'forward_guard.py') {
        Copy-Item -LiteralPath (Join-Path $here "herdr-bridge\$name") -Destination $bridge -Force
    }
    # Preserve explicit paths and the legacy per-user interpreter. Select a
    # resolved PATH application only at install time; never run a probe or a Store alias.
    $legacyPythonw = Join-Path $InstallHome 'AppData\Local\Programs\Python\Python313\pythonw.exe'
    if (!$relay.Contains('pythonw') -and !(Test-Path -LiteralPath $legacyPythonw -PathType Leaf)) {
        $pythonw = Get-Command pythonw.exe -CommandType Application -All -ErrorAction SilentlyContinue |
            Where-Object { $_.Path -match '^[a-z]:\\' -and $_.Path -notmatch '\\Microsoft\\WindowsApps\\' } |
            Select-Object -First 1
        if ($pythonw) { $relay.pythonw = $pythonw.Path }
    }
    $relay.vps = $Vps
    if ($PSBoundParameters.ContainsKey('SshKey') -or !$relay.Contains('key')) { $relay.key = $SshKey }
    $relay.oab = $server
    $relay.oabPort = $OabPort
    $relay.profile = $OabProfile
    if ($relay.Contains('port')) { $relay.port = $OabPort }
    Save-Config $relayPath $relay
    Write-Output "relay: $bridge (relay.json -> $Vps)"
}
Write-Output 'Done. Restart Herdr and pick the colby layout.'
