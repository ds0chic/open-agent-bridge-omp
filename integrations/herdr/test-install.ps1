# Offline Windows PowerShell 5.1 regression. Only writes to one owned temp tree.
$ErrorActionPreference = 'Stop'
$root = Join-Path ([IO.Path]::GetTempPath()) ('oab-herdr-' + [guid]::NewGuid().ToString('N'))
$bin = Join-Path $root 'stub bin'
$homeDir = Join-Path $root 'test home'
$cfg = Join-Path $homeDir '.config\herdr-app\bridge-alerts.json'
$relay = Join-Path $homeDir 'herdr-bridge\relay.json'
$scriptPath = Join-Path $PSScriptRoot 'install.ps1'
function Read-NoBom([string]$Path) {
    $b = [IO.File]::ReadAllBytes($Path)
    if ($b.Length -lt 2 -or $b[0] -ne 123) { throw "Not BOM-free JSON: $Path" }
    return (ConvertFrom-Json -InputObject ([Text.UTF8Encoding]::new($false,$true).GetString($b)))
}
$savedPath = $env:PATH
try {
    New-Item -ItemType Directory -Path $bin -Force | Out-Null
    foreach ($name in 'oab.exe','oab-server.exe') {
        [IO.File]::WriteAllBytes((Join-Path $bin $name), [byte[]]@())
    }
    # A non-version-specific local PATH entry is selected without executing it.
    $fakePython = Join-Path $bin 'pythonw.exe'
    [IO.File]::WriteAllBytes($fakePython, [byte[]]@())
    $env:PATH = "$bin;$savedPath"
    & $scriptPath -InstallHome $homeDir -BinDir $bin -Vps example.invalid -OabPort 52371 -OabProfile DEV -SshKey 'fixture'
    $pythonFiles = @(Get-ChildItem -LiteralPath (Split-Path $relay) -Filter '*.py' | Sort-Object Name | ForEach-Object { $_.Name })
    if (($pythonFiles -join ',') -ne 'bridge.py,forward_guard.py,relay.py') { throw "Unexpected relay installation: $pythonFiles" }
    $firstRelay = Read-NoBom $relay
    if ($firstRelay.pythonw -ne $fakePython) { throw 'PATH interpreter not recorded' }
    $firstRelay.pythonw = Join-Path $root 'custom python\pythonw.exe'
    [IO.File]::WriteAllText($relay, (ConvertTo-Json -InputObject $firstRelay), [Text.UTF8Encoding]::new($false))
    $first = Read-NoBom $cfg
    if ($first.launchers.codex.argv[1] -ne 'wrap' -or $first.launchers.codex.argv[2] -ne 'codex' -or !$first.launchers.codex.prompt) { throw 'Invalid Codex launcher' }
    # Simulate a legacy BOM and custom nested settings before repeating setup.
    $first | Add-Member -NotePropertyName custom -NotePropertyValue ([ordered]@{ values = @(1,2); label = [string][char]0x4e2d })
    $first.launchers.codex = [ordered]@{ argv=@('oab','codex','start') }
    $first.launchers.omp.argv = @('custom omp')
    [IO.File]::WriteAllText($cfg, (ConvertTo-Json -InputObject $first -Depth 10), [Text.UTF8Encoding]::new($true))
    & $scriptPath -InstallHome $homeDir -BinDir $bin -Vps example.invalid
    $second = Read-NoBom $cfg
    $r = Read-NoBom $relay
    if ($r.pythonw -ne $firstRelay.pythonw) { throw 'Configured interpreter was overwritten' }
    if ($second.custom.values.Count -ne 2 -or $second.custom.label -ne [string][char]0x4e2d -or $second.launchers.omp.argv[0] -ne 'custom omp') { throw 'Custom configuration was lost' }
    if (!$second.launchers.codex.prompt -or $second.launchers.codex.argv[1] -ne 'wrap') { throw 'Legacy launcher not upgraded' }
    if ($second.oabPort -ne 52371 -or $second.profile -ne 'dev' -or $r.oabPort -ne 52371 -or $r.profile -ne 'dev' -or $r.key -ne 'fixture') { throw 'Profile mismatch after reinstall' }
    # A default profile may also use a non-4999 port. Preserve a custom launcher.
    $legacyHome = Join-Path $root 'legacy'
    $legacyCfg = Join-Path $legacyHome '.config\herdr-app\bridge-alerts.json'
    New-Item -ItemType Directory -Path (Split-Path $legacyCfg) -Force | Out-Null
    [IO.File]::WriteAllText($legacyCfg, '{"port":52374,"launchers":{"codex":{"argv":["custom","codex","start"]}}}', [Text.UTF8Encoding]::new($false))
    & $scriptPath -InstallHome $legacyHome -BinDir $bin
    $legacy = Read-NoBom $legacyCfg
    if ($legacy.port -ne 52374 -or $legacy.oabPort -ne 52374 -or $legacy.profile -ne 'default' -or $legacy.launchers.codex.argv[0] -ne 'custom') { throw 'Legacy default endpoint or launcher changed' }

    # Only synthetic rows; never enumerate or stop a real process.
    . (Join-Path $PSScriptRoot 'mods\colby-tabs\close-targets.ps1')
    $relayHome = Join-Path $homeDir 'herdr-bridge'
    function Row($n, $parent, $name, $cmdline, $created) {
        [pscustomobject]@{ ProcessId=$n; ParentProcessId=$parent; Name=$name; CommandLine=$cmdline; CreationDate=$created }
    }
    $rows = @(
        Row 11 1 'pythonw.exe' ('"C:\Python\pythonw.exe" "' + $relayHome + '\relay.py" --escaped') 10
        Row 12 11 'pythonw.exe' ('pythonw.exe "' + $relayHome + '\bridge.py"') 11
        Row 13 11 'ssh.exe' 'ssh.exe -R 127.0.0.1:47000:127.0.0.1:47000 example.invalid' 11
        Row 14 11 'oab.exe' 'oab up --no-migrate' 11
        Row 15 14 'oab-server.exe' 'oab-server --headless' 12
        Row 16 11 'pythonw.exe' 'pythonw.exe "C:\other\bridge.py"' 13
        Row 17 90 'ssh.exe' 'ssh.exe -R 127.0.0.1:47000:127.0.0.1:47000 example.invalid' 12
        Row 18 11 'ssh.exe' 'ssh.exe -R 127.0.0.1:47000:127.0.0.1:47000 example.invalid' 1
        Row 19 11 'oab-server.exe' 'oab-server --headless' 11
    )
    $targets = @(Get-HerdrCloseTargets -Processes $rows -RelayHome $relayHome)
    if (($targets.ProcessId -join ',') -ne '11,12,13') { throw 'Shared Hub or unrelated process in close list' }
    Write-Output "Herdr install/reinstall passed (PowerShell $($PSVersionTable.PSVersion))"
} finally {
    $env:PATH = $savedPath
    if (Test-Path -LiteralPath $root) { Remove-Item -Recurse -Force -LiteralPath $root }
}
