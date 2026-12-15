# Close everything Herdr runs: the Herdr window, herdr-core (every terminal),
# OMP, and the relay with the OAB registry. Run by colby-tabs' 「全部关闭」.
#
# The window must go first: while it is open it starts herdr-core again as soon
# as core stops, and the new core resumes every parked terminal with its OMP.
# Closing the window ends this script too (it is the window's child), so the
# script first starts a copy of itself through WMI, outside the window's process
# tree, and that copy does the work.
# -DryRun lists what would be stopped and stops nothing.
param([switch]$DryRun, [switch]$Detached)

$log = Join-Path $env:TEMP 'herdr-close-all.log'
function Write-Step($text) { "$(Get-Date -Format o) $text" | Out-File -FilePath $log -Append -Encoding utf8 }

if (-not $DryRun -and -not $Detached) {
    $startup = New-CimInstance -CimClass (Get-CimClass Win32_ProcessStartup) -Property @{ ShowWindow = [uint16]0 } -ClientOnly
    $cmd = "`"$((Get-Process -Id $PID).Path)`" -NoProfile -NonInteractive -ExecutionPolicy Bypass -WindowStyle Hidden -File `"$PSCommandPath`" -Detached"
    $r = Invoke-CimMethod -ClassName Win32_Process -MethodName Create -Arguments @{ CommandLine = $cmd; ProcessStartupInformation = $startup }
    Write-Step "close-all handed off pid=$($r.ProcessId) result=$($r.ReturnValue)"
    exit $r.ReturnValue
}

Write-Step "close-all start dryRun=$DryRun"

# 1. The Herdr window, so nothing starts herdr-core again.
$apps = @(Get-Process herdr-app -ErrorAction SilentlyContinue)
Write-Step "herdr-app windows: $($apps.Count)"
if (-not $DryRun) {
    foreach ($a in $apps) { [void]$a.CloseMainWindow() }
    $apps | Wait-Process -Timeout 3 -ErrorAction SilentlyContinue
    Get-Process herdr-app -ErrorAction SilentlyContinue | Stop-Process -Force
}

# 2. `hc server stop` parks kept terminals, so their sessions recover on the
#    next start.
if (-not $DryRun) {
    & (Join-Path $env:LOCALAPPDATA 'Programs\herdr-core\hc.exe') server stop *>> $log
    Write-Step "hc server stop exit=$LASTEXITCODE"
}

# 3. Leftover core, every OMP, and the relay tree (bridge.py, ssh tunnel, OAB
#    registry) plus a registry started on its own. Checked again until nothing
#    is left.
function Get-Targets {
    @(Get-CimInstance Win32_Process | Where-Object {
        $_.Name -eq 'herdr-core.exe' -or $_.Name -eq 'omp.exe' -or
        ($_.Name -eq 'hc.exe' -and $_.CommandLine -match '\sserve(\s|$)') -or
        ($_.Name -eq 'pythonw.exe' -and $_.CommandLine -match 'herdr-bridge\\relay\.py') -or
        ($_.Name -eq 'node.exe' -and $_.CommandLine -match 'registry start --port 4999')
    })
}
for ($round = 1; $round -le 5; $round++) {
    $targets = Get-Targets
    if (-not $targets.Count) { break }
    foreach ($p in $targets) { Write-Step "round $round stop pid=$($p.ProcessId) $($p.Name)" }
    if ($DryRun) { break }
    taskkill.exe /T /F @($targets | ForEach-Object { '/PID'; $_.ProcessId }) *> $null
    Start-Sleep -Milliseconds 500
}
Write-Step "close-all done left=$(if ($DryRun) { 'dry-run' } else { (Get-Targets).Count })"
