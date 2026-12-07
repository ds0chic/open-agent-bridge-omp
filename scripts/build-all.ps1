<#
.SYNOPSIS
  Build OAB V2 Backend + Decoupled Frontend Panel into dist\
#>
[CmdletBinding()]
param(
  [switch]$DebugBuild
)

$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $PSScriptRoot
$env:CARGO_TARGET_DIR = Join-Path $RepoRoot "target"

& (Join-Path $PSScriptRoot "build-backend.ps1") -DebugBuild:$DebugBuild

$Manifest = Join-Path $RepoRoot "frontend\Cargo.toml"
$OutProfile = if ($DebugBuild) { "debug" } else { "release" }
$TargetBinDir = Join-Path $RepoRoot "target\$OutProfile"

Write-Host "[build-all] Building decoupled frontend panel ($OutProfile)..." -ForegroundColor Cyan
if ($DebugBuild) {
  cargo build --manifest-path $Manifest
} else {
  cargo build --manifest-path $Manifest --release
}
if ($LASTEXITCODE -ne 0) { throw "Frontend build failed" }

$DistBin = Join-Path $RepoRoot "dist\bin"
$PanelSrc = Join-Path $TargetBinDir "oab-panel.exe"
if (-not (Test-Path $PanelSrc)) { throw "Missing expected binary: $PanelSrc" }
Copy-Item -Force $PanelSrc (Join-Path $DistBin "oab-panel.exe")

Write-Host "[build-all] OK -> $DistBin (backend + frontend)" -ForegroundColor Green
