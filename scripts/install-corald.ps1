# Installs corald as a user-level scheduled task that runs 100% hidden.
# No elevation needed. Builds the project first.
#
# Windowless launch: Task Scheduler runs wscript.exe (no console) -> a generated
# .vbs that launches a hidden PowerShell supervisor -> node. wscript avoids the
# Windows Terminal console-handoff window that a direct powershell.exe task leaks.
# The supervisor passes its PID to corald, so corald shuts down when it dies.
$ErrorActionPreference = 'Stop'

$repoRoot = Split-Path $PSScriptRoot -Parent
if (-not (Get-Command node -ErrorAction SilentlyContinue)) { throw 'Node.js not found on PATH' }
# Node's own path, not the command's: that can be a version manager's shim. Links stay unresolved,
# because nvm for Windows keeps one stable link and moves it between versions.
$node = (& node -p 'process.execPath').Trim()
$npm = (Get-Command npm.cmd -ErrorAction SilentlyContinue).Source
if (-not $npm) { throw 'npm not found on PATH' }

Write-Output 'Building project...'
Push-Location $repoRoot
try {
    & $npm run build
    if ($LASTEXITCODE -ne 0) { throw 'Build failed' }
} finally {
    Pop-Location
}

$coraldJs = Join-Path $repoRoot 'dist\daemon\corald.js'
if (-not (Test-Path $coraldJs)) { throw 'corald.js not found after build' }

# Stop the previous task and process before rotating its open log.
if (Get-ScheduledTask -TaskName 'coral-corald' -ErrorAction SilentlyContinue) {
    Stop-ScheduledTask -TaskName 'coral-corald' -ErrorAction SilentlyContinue
    Start-Sleep -Seconds 1
}
Get-CimInstance Win32_Process -Filter "name='node.exe'" |
    Where-Object { $_.CommandLine -like '*dist\daemon\corald.js*' } |
    ForEach-Object { Stop-Process -Id $_.ProcessId -Force }


$coralDir = Join-Path $env:USERPROFILE '.coral'
New-Item -ItemType Directory -Force $coralDir | Out-Null
$logPath = Join-Path $coralDir 'corald.log'

# Rotate old log so new log starts clean
if (Test-Path $logPath) {
    $oldLog = Join-Path $coralDir ('corald.log.' + [datetime]::Now.ToString('yyyyMMdd-HHmmss'))
    Move-Item -Path $logPath -Destination $oldLog -Force -ErrorAction SilentlyContinue
}

# Recreate the log before the wrapper writes fresh UTF-8 output.
New-Item -ItemType File -Path $logPath -Force | Out-Null

# Remove wrappers from older task definitions. run-corald-hidden.vbs is an active
# wrapper again (regenerated below), so it is not removed here.
foreach ($staleName in @('run-corald.cmd')) {
    $stalePath = Join-Path $PSScriptRoot $staleName
    if (Test-Path $stalePath) { Remove-Item $stalePath -Force }
}

# Inner supervisor: hidden PowerShell that runs node. It hands corald the PID of
# its parent -- the wscript launcher, which is the task's direct process. Stop-
# ScheduledTask reliably kills wscript but not this grandchild tree, so corald
# watches wscript and self-exits when the task stops.
# The wrapper relaunches node after a crash while wscript is alive: Task Scheduler's
# RestartCount only covers a failure to LAUNCH the task, never a nonzero exit of the
# action, so without this loop a dead corald stays dead until the next logon.
# Exit 0 is corald's own shutdown (wscript gone), so it ends the loop.
$wrapperPath = Join-Path $PSScriptRoot 'run-corald-hidden.ps1'
$wrapperContent = @(
    '$ErrorActionPreference = ''Stop''',
    ('$node = ''{0}''' -f $node.Replace("'", "''")),
    ('$corald = ''{0}''' -f $coraldJs.Replace("'", "''")),
    ('$log = ''{0}''' -f $logPath.Replace("'", "''")),
    '$supervisor = (Get-CimInstance Win32_Process -Filter "ProcessId=$PID").ParentProcessId',
    'if (-not $supervisor) { $supervisor = $PID }',
    'while ($true) {',
    '    & $node $corald --log $log --supervisor-pid $supervisor',
    '    $code = $LASTEXITCODE',
    '    if ($code -eq 0 -or -not (Get-Process -Id $supervisor -ErrorAction SilentlyContinue)) { exit $code }',
    '    Add-Content -Path $log -Value ("{0} corald exited with code {1}; relaunching in 10s" -f (Get-Date).ToUniversalTime().ToString(''o''), $code)',
    '    Start-Sleep -Seconds 10',
    '}'
)
[System.IO.File]::WriteAllLines(
    $wrapperPath,
    $wrapperContent,
    (New-Object System.Text.UTF8Encoding($false))
)

$powershell = "$env:SystemRoot\System32\WindowsPowerShell\v1.0\powershell.exe"

# Outer launcher: wscript.exe is a GUI-subsystem process with no console, and
# WScript.Shell.Run with window style 0 (SW_HIDE) launches the PowerShell
# supervisor hidden. conhost honors SW_HIDE, so the Windows Terminal
# default-terminal handoff never opens a visible window under Task Scheduler
# (which it does when the task launches powershell.exe directly). Waiting on the
# child (True) keeps wscript as the task-tracked process, keeps the whole tree in
# the task job object for Stop-ScheduledTask, and propagates the wrapper's exit code
# to Task Scheduler.
$vbsPath = Join-Path $PSScriptRoot 'run-corald-hidden.vbs'
$psInner = '"{0}" -NoProfile -NonInteractive -WindowStyle Hidden -ExecutionPolicy Bypass -File "{1}"' -f $powershell, $wrapperPath
$vbsArg = $psInner -replace '"', '""'
$vbsContent = @(
    "' corald hidden launcher (generated by install-corald.ps1). Do not edit by hand.",
    'Set sh = CreateObject("WScript.Shell")',
    ('rc = sh.Run("' + $vbsArg + '", 0, True)'),
    'WScript.Quit rc'
)
[System.IO.File]::WriteAllLines(
    $vbsPath,
    $vbsContent,
    (New-Object System.Text.ASCIIEncoding)
)

$wscript = "$env:SystemRoot\System32\wscript.exe"
$action = New-ScheduledTaskAction -Execute $wscript `
    -Argument "//B `"$vbsPath`"" `
    -WorkingDirectory $repoRoot
$trigger = New-ScheduledTaskTrigger -AtLogOn -User $env:USERNAME
$settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries `
    -ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 3 `
    -RestartInterval ([TimeSpan]::FromMinutes(1)) -Hidden
Register-ScheduledTask -TaskName 'coral-corald' -Action $action -Trigger $trigger `
    -Settings $settings -Force | Out-Null

# Use restart script for startup and health check
& "$PSScriptRoot/restart-corald.ps1"

Write-Output 'coral daemon installed as hidden scheduled task coral-corald and running'
