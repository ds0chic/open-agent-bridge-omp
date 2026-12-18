# Close everything Herdr runs: herdr-core (every terminal), OMP, the relay with
# its transport children, then the Herdr window. Run by colby-tabs' 「全部关闭」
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

# 2. Stop only the named processes and direct transport children. Recheck
# the creation time before acting on a process from the earlier snapshot.
. (Join-Path $PSScriptRoot 'close-targets.ps1')
$targets = @(Get-HerdrCloseTargets -Processes @(Get-CimInstance Win32_Process) -RelayHome (Join-Path $HOME 'herdr-bridge'))
foreach ($p in $targets) {
    Write-Step "stop pid=$($p.ProcessId) $($p.Name)"
    if ($DryRun -or !$p.CreationDate) { continue }
    try {
        $current = Get-Process -Id $p.ProcessId -ErrorAction Stop
        if (($current.StartTime - $p.CreationDate).Duration().TotalMilliseconds -lt 1) {
            Stop-Process -InputObject $current -Force -ErrorAction Stop
        }
    } catch { Write-Step "skip pid=$($p.ProcessId): $_" }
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
