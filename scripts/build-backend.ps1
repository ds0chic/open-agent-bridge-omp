<#
.SYNOPSIS
  Build headless OAB Backend ONLY (zero GUI dependencies) into dist\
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

$ConnectorRoot = Join-Path $RepoRoot "connectors"
Get-ChildItem -LiteralPath $ConnectorRoot -Recurse -File -Force | ForEach-Object {
  $dest = Join-Path $DistConn ($_.FullName.Substring($ConnectorRoot.Length + 1))
  if ($_.Name -like "*.test.mjs") {
    # An incremental build may still contain this exact source test from an older package.
    if (Test-Path -LiteralPath $dest -PathType Leaf) { Remove-Item -LiteralPath $dest -Force }
  } else {
    New-Item -ItemType Directory -Force -Path (Split-Path -Parent $dest) | Out-Null
    Copy-Item -LiteralPath $_.FullName -Destination $dest -Force
  }
}
Write-Host "[build-backend] OK -> $DistBin (backend-only)" -ForegroundColor Green
