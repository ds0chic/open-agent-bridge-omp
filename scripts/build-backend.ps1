<#
.SYNOPSIS
  Build headless OAB V2 Backend ONLY (zero GUI dependencies) into dist\
#>
[CmdletBinding()]
param(
  [switch]$DebugBuild
)

$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $PSScriptRoot
$env:CARGO_TARGET_DIR = Join-Path $RepoRoot "target"

$Manifest = Join-Path $RepoRoot "backend\Cargo.toml"
$OutProfile = if ($DebugBuild) { "debug" } else { "release" }
$TargetBinDir = Join-Path $RepoRoot "target\$OutProfile"

Write-Host "[build-backend] Building headless backend workspace ($OutProfile)..." -ForegroundColor Cyan
if ($DebugBuild) {
  cargo build --manifest-path $Manifest --workspace
} else {
  cargo build --manifest-path $Manifest --workspace --release
}
if ($LASTEXITCODE -ne 0) { throw "Backend build failed" }

$DistBin = Join-Path $RepoRoot "dist\bin"
$DistConn = Join-Path $RepoRoot "dist\connectors"
New-Item -ItemType Directory -Force -Path $DistBin | Out-Null
New-Item -ItemType Directory -Force -Path $DistConn | Out-Null

foreach ($bin in @("oab-server.exe", "oab.exe", "open-agent-bridge.exe")) {
  $src = Join-Path $TargetBinDir $bin
  if (-not (Test-Path $src)) { throw "Missing expected binary: $src" }
  Copy-Item -Force $src (Join-Path $DistBin $bin)
}

Copy-Item -Recurse -Force (Join-Path $RepoRoot "connectors\*") $DistConn
Write-Host "[build-backend] OK -> $DistBin (backend-only)" -ForegroundColor Green
