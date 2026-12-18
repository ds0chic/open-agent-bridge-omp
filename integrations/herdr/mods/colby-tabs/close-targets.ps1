# Pure process-snapshot selector, also used by the offline installer fixture.
# Never expand a process tree: relay or OMP may briefly be an ancestor of
# oab.exe and the independent shared Hub while the CLI starts it.
function Get-HerdrCloseTargets([object[]]$Processes, [string]$RelayHome) {
    $python = '^\s*(?:"[^"\r\n]*pythonw\.exe"|[^\s"]*pythonw\.exe)\s+'
    $relay = $python + '"?' + [regex]::Escape((Join-Path $RelayHome 'relay.py')) + '"?(?:\s|$)'
    $bridge = $python + '"?' + [regex]::Escape((Join-Path $RelayHome 'bridge.py')) + '"?\s*$'
    $tunnel = '\s-R\s+127\.0\.0\.1:47000:127\.0\.0\.1:47000(?:\s|$)'
    $owners = @{}
    foreach ($p in $Processes) {
        if ($p.Name -eq 'pythonw.exe' -and $p.CommandLine -match $relay) {
            $owners[$p.ProcessId] = $p.CreationDate
            $p
        } elseif (($p.Name -in @('herdr-core.exe','omp.exe')) -or
                 ($p.Name -eq 'hc.exe' -and $p.CommandLine -match '\sserve(\s|$)')) {
            $p
        }
    }
    foreach ($p in $Processes) {
        if ($null -eq $p.ParentProcessId) { continue }
        $started = $owners[$p.ParentProcessId]
        if (!$started -or !$p.CreationDate -or $p.CreationDate -lt $started) { continue }
        if (($p.Name -eq 'pythonw.exe' -and $p.CommandLine -match $bridge) -or
            ($p.Name -eq 'ssh.exe' -and $p.CommandLine -match $tunnel)) {
            $p
        }
    }
}
