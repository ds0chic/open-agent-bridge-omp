# Close everything Herdr runs: herdr-core (every terminal), OMP, the relay with
# the OAB registry (4999), then the Herdr window. Run by colby-tabs' 「全部关闭」
# as a hidden child of the window: closing the window is the last step, so it
# does not matter that the window's job ends this script with it.
# -DryRun lists what would be stopped and stops nothing.
param([switch]$DryRun)

$log = Join-Path $env:TEMP 'herdr-close-all.log'
function Write-Step($text) { "$(Get-Date -Format o) $text" | Out-File -FilePath $log -Append -Encoding utf8 }
Write-Step "close-all start dryRun=$DryRun"

# 1. `hc server stop` parks kept terminals, so their sessions recover on the
#    next start. It must come first: a kept shell that outlives OMP would start
#    the recovered OMP again.
if (-not $DryRun) {
    & (Join-Path $env:LOCALAPPDATA 'Programs\herdr-core\hc.exe') server stop *>> $log
    Write-Step "hc server stop exit=$LASTEXITCODE"
}

# 2. One snapshot, one taskkill: leftover core, every OMP, and the relay tree
#    (bridge.py, ssh tunnel, OAB registry) plus a registry started on its own.
$targets = @(Get-CimInstance Win32_Process | Where-Object {
    $_.Name -eq 'herdr-core.exe' -or $_.Name -eq 'omp.exe' -or
    ($_.Name -eq 'hc.exe' -and $_.CommandLine -match '\sserve(\s|$)') -or
    ($_.Name -eq 'pythonw.exe' -and $_.CommandLine -match 'herdr-bridge\\relay\.py') -or
    ($_.Name -eq 'node.exe' -and $_.CommandLine -match 'registry start --port 4999')
})
foreach ($p in $targets) { Write-Step "stop pid=$($p.ProcessId) $($p.Name)" }
if (-not $DryRun -and $targets.Count) {
    taskkill.exe /T /F @($targets | ForEach-Object { '/PID'; $_.ProcessId }) *> $null
}

# 3. The Herdr window last; this script ends with it.
$apps = @(Get-Process herdr-app -ErrorAction SilentlyContinue)
Write-Step "herdr-app windows: $($apps.Count)"
if (-not $DryRun) {
    foreach ($a in $apps) { [void]$a.CloseMainWindow() }
    $apps | Wait-Process -Timeout 3 -ErrorAction SilentlyContinue
    Get-Process herdr-app -ErrorAction SilentlyContinue | Stop-Process -Force
}
Write-Step 'close-all done'
