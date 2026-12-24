# Restart the coral daemon via the scheduled task.
# Kills any orphaned corald node process, starts the task, and waits for health.
$ErrorActionPreference = 'Stop'

$taskName = 'coral-corald'

# Stop the task if it's registered
try {
    Stop-ScheduledTask -TaskName $taskName -ErrorAction SilentlyContinue
} catch { }
Start-Sleep -Seconds 1

# Kill any corald Node process left behind by the previous task definition.
Get-CimInstance Win32_Process -Filter "name='node.exe'" |
    Where-Object { $_.CommandLine -like '*dist\daemon\corald.js*' } |
    ForEach-Object {
        Write-Output ("killing corald PID {0}" -f $_.ProcessId)
        Stop-Process -Id $_.ProcessId -Force
    }
Start-Sleep -Milliseconds 500

# Start the daemon through the scheduled task
Start-ScheduledTask -TaskName $taskName
Write-Output 'started coral-corald'

# Wait for the task to show as Running
$taskRunning = $false
for ($i = 0; $i -lt 10; $i++) {
    Start-Sleep -Seconds 1
    try {
        $task = Get-ScheduledTask -TaskName $taskName
        if ($task.State -eq 'Running') {
            $taskRunning = $true
            break
        }
    } catch { }
}
if (-not $taskRunning) {
    throw 'coral-corald task did not transition to Running state'
}

# Poll health endpoint for ok=true and protocolVersion=2
Write-Output 'Waiting for corald to become healthy...'
$healthy = $false
for ($i = 0; $i -lt 15; $i++) {
    Start-Sleep -Seconds 1
    try {
        $r = Invoke-WebRequest -Uri 'http://127.0.0.1:7370/healthz' -UseBasicParsing -TimeoutSec 1 -ErrorAction SilentlyContinue
        if ($r.StatusCode -eq 200) {
            $body = $r.Content | ConvertFrom-Json
            if ($body.ok -eq $true -and $body.protocolVersion -eq 2) {
                Write-Output ("corald healthy: machine={0} protocolVersion={1}" -f $body.machine, $body.protocolVersion)
                $healthy = $true
                break
            }
        }
    } catch { }
}
if (-not $healthy) {
    throw 'corald did not become healthy (ok=true, protocolVersion=2) within 15 seconds'
}
Write-Output 'corald restarted and healthy'
