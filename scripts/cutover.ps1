<#
.SYNOPSIS
  Enroll the default profile during a maintenance window with the previous Hub stopped.
#>
[CmdletBinding()]
param([switch]$Build, [switch]$BackendOnly, [switch]$LaunchPanel, [string]$Rollback)
$ErrorActionPreference = 'Stop'
$RepoRoot = Split-Path -Parent $PSScriptRoot
$InstallRoot = Join-Path $env:LOCALAPPDATA 'open-agent-bridge'
$InstallBin = Join-Path $InstallRoot 'bin'
$InstallConn = Join-Path $InstallRoot 'connectors'
$DistBin = Join-Path $RepoRoot 'dist/bin'
$DistConn = Join-Path $RepoRoot 'dist/connectors'
$base = 'http://127.0.0.1:4999'
$paths = @($InstallBin, $InstallConn, "$HOME/.gemini/config/plugins/oab", "$HOME/.gemini/config/config.json",
           "$HOME/.omp/agent/extensions/open-agent-bridge.ts", "$HOME/.omp/agent/mcp.json")
function Restore-Checkpoint($dir) {
    $manifest = Get-Content -LiteralPath (Join-Path $dir 'state.json') -Raw | ConvertFrom-Json
    if ($manifest.format -ne 1 -or $manifest.present.Count -ne $paths.Count -or
        $manifest.destinations.Count -ne $paths.Count -or $manifest.PSObject.Properties.Name -notcontains 'userPath') {
        throw "Invalid checkpoint manifest in $dir"
    }
    for ($i = 0; $i -lt $paths.Count; $i++) {
        if ($manifest.present[$i] -isnot [bool] -or $manifest.destinations[$i] -ne $paths[$i]) { throw "Checkpoint destination mismatch at $i" }
        $copy = Join-Path $dir "$i"
        if ($manifest.present[$i] -and !(Test-Path -LiteralPath $copy)) { throw "Incomplete checkpoint $dir" }
    }
    for ($i = 0; $i -lt $paths.Count; $i++) {
        if (Test-Path -LiteralPath $paths[$i]) { Remove-Item -LiteralPath $paths[$i] -Recurse -Force }
        if ($manifest.present[$i]) { Copy-Item -LiteralPath (Join-Path $dir "$i") -Destination $paths[$i] -Recurse }
    }
    [Environment]::SetEnvironmentVariable('Path', $manifest.userPath, 'User')
}
function Invoke-Oab([string[]]$Arguments) {
    & (Join-Path $InstallBin 'oab.exe') @Arguments
    if ($LASTEXITCODE -ne 0) { throw "oab $Arguments exited $LASTEXITCODE" }
}
# An administrator stops the previous installation using its own lifecycle command.
$listeners = [Net.NetworkInformation.IPGlobalProperties]::GetIPGlobalProperties().GetActiveTcpListeners()
if ($listeners.Port -contains 4999) { throw 'Port 4999 is occupied. Stop its owner before cutover or rollback.' }
if ($Rollback) {
    throw 'A package checkpoint does not restore SQLite. Stop the Hub and follow backend/crates/oab-store/MIGRATION.md before restoring a legacy package offline.'
}
if ($Build -or !(Test-Path (Join-Path $DistBin 'oab-server.exe'))) {
    $script = if ($BackendOnly) { 'build-backend.ps1' } else { 'build-all.ps1' }
    & (Join-Path $PSScriptRoot $script)
}
$bins = @('oab-server.exe', 'oab.exe', 'open-agent-bridge.exe')
if (!$BackendOnly) { $bins += 'oab-panel.exe' }
foreach ($bin in $bins) { if (!(Test-Path (Join-Path $DistBin $bin) -PathType Leaf)) { throw "Missing $bin" } }
$server = Join-Path $DistBin 'oab-server.exe'
$version = (& $server --version | Out-String).Trim()
if ($LASTEXITCODE -ne 0 -or $version -notmatch '^oab-server 2\.') { throw "Unexpected backend version: $version" }
$check = (& $server --check-config --profile default --port 4999 | Out-String) | ConvertFrom-Json
if ($LASTEXITCODE -ne 0 -or $check.product -ne 'open-agent-bridge' -or $check.profile -ne 'default' -or
    $check.protocol -ne 4 -or $check.schema -ne 4 -or $check.port -ne 4999) { throw 'Expected a compatible V4 Hub and default profile' }
$previousVersion = $null
$previousServer = Join-Path $InstallBin 'oab-server.exe'
if (Test-Path -LiteralPath $previousServer) {
    $previousVersion = (& $previousServer --version | Out-String).Trim()
    if ($LASTEXITCODE -ne 0 -or $previousVersion -notmatch '^oab-server [0-9]+\.') { throw 'Unrecognized existing backend installation' }
}
$userPath = [Environment]::GetEnvironmentVariable('Path', 'User')
$dir = Join-Path $InstallRoot ('checkpoints/' + [guid]::NewGuid().ToString())
New-Item $dir -ItemType Directory -Force | Out-Null
$present = @(foreach ($path in $paths) { Test-Path -LiteralPath $path })
for ($i = 0; $i -lt $paths.Count; $i++) {
    if ($present[$i]) { Copy-Item -LiteralPath $paths[$i] -Destination (Join-Path $dir "$i") -Recurse }
}
@{ format = 1; userPath = $userPath; present = $present; destinations = $paths; previousVersion = $previousVersion } | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $dir 'state.json')
Write-Output "Package checkpoint $dir does not include the database. See backend/crates/oab-store/MIGRATION.md."
$enrolling = $false
try {
    New-Item -ItemType Directory -Force -Path $InstallBin, $InstallConn | Out-Null
    foreach ($bin in $bins) { Copy-Item -Force (Join-Path $DistBin $bin) $InstallBin }
    Copy-Item -Recurse -Force (Join-Path $DistConn '*') $InstallConn
    [Environment]::SetEnvironmentVariable('Path', (@($InstallBin) + @(($userPath -split ';') | Where-Object { $_ -and $_ -ne $InstallBin }) -join ';'), 'User')
    Invoke-Oab @('--profile', 'default', 'setup', 'antigravity', '--desktop', '--backend-url', $base)
    Invoke-Oab @('--profile', 'default', 'setup', 'omp', '--backend-url', $base)
    # From here, failure or a closed port does NOT imply the schema rolled back.
    $enrolling = $true
    Invoke-Oab @('--profile', 'default', 'up', '--backend-url', $base, '--port', '4999')
} catch {
    $listeners = [Net.NetworkInformation.IPGlobalProperties]::GetIPGlobalProperties().GetActiveTcpListeners()
    if ($enrolling) {
        Write-Warning 'Enrollment attempted. Keep the V4 binaries in place. Check the committed schema and use the documented offline restore if a downgrade is needed.'
    } elseif ($listeners.Port -notcontains 4999) { Restore-Checkpoint $dir }
    throw
}
Invoke-Oab @('--profile', 'default', 'doctor', '--backend-url', $base)
if ($LaunchPanel) { Invoke-Oab @('--profile', 'default', 'panel', '--backend-url', $base) }
