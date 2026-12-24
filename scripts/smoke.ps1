#!/usr/bin/env pwsh
# Live Coral smoke test. Uses only local daemon/admin surfaces; no model call.

$ErrorActionPreference = 'Stop'
$failed = $false
$node = 'node'
$scriptDir = Split-Path -Parent $PSCommandPath
$rootDir = Split-Path -Parent $scriptDir
$cli = Join-Path $rootDir 'dist\cli.js'
$coralHttp = 'http://127.0.0.1:7370'

function Read-Outbox([string]$RequestId) {
    $raw = & $node $cli outbox $RequestId 2>&1 | Out-String
    return ($raw | ConvertFrom-Json).requests[0]
}

function Wait-ForPhase([string]$RequestId, [string[]]$Phases, [int]$Attempts = 40) {
    $record = $null
    for ($attempt = 0; $attempt -lt $Attempts; $attempt++) {
        $record = Read-Outbox $RequestId
        if ($record.phase -in $Phases) { return $record }
        Start-Sleep -Milliseconds 250
    }
    return $record
}

Write-Host "`n=== Coral Smoke Test ==="

Write-Host "`n[CHECK 1] graph shows this machine online with its projects"
$machine = $null
try {
    $machine = (Invoke-RestMethod -Uri "$coralHttp/healthz").machine
    $graph = Invoke-RestMethod -Uri "$coralHttp/graph"
    $online = $graph.presence.$machine -eq 'online'
    $projects = @($graph.dir | Where-Object { $_.machine -eq $machine -and $_.kind -eq 'project' }).Count
    if ($online -and $projects -gt 0) {
        Write-Host "  [PASS] $machine is online with $projects project(s)"
    } else {
        Write-Host "  [FAIL] online=$online projects=$projects (a project appears once an omp session has run in it)"
        $failed = $true
    }
} catch {
    Write-Host "  [FAIL] graph errored: $_"
    $failed = $true
}

Write-Host "`n[CHECK 2] a missing live target on this machine is refused at once"
try {
    $missingBody = @{ to = "$machine/coral/omp/@missing-smoke"; body = 'lifecycle smoke'; from = @{ harness = 'service'; session = 'smoke' } } | ConvertTo-Json
    $submission = Invoke-RestMethod -Method Post -Uri "$coralHttp/request" -ContentType 'application/json' -Body $missingBody
    Write-Host "  [FAIL] corald accepted request $($submission.requestId)"
    $failed = $true
} catch {
    $status = [int]$_.Exception.Response.StatusCode
    if ($status -eq 404) {
        Write-Host '  [PASS] refused with 404'
    } else {
        Write-Host "  [FAIL] status=$status $_"
        $failed = $true
    }
}

Write-Host "`n[CHECK 3] request, acceptance, and completion stay distinct"
$worker = "smoke-$PID"
try {
    $registerBody = @{ harness = 'service'; session = $worker; activity = 'lifecycle smoke' } | ConvertTo-Json
    Invoke-RestMethod -Method Post -Uri "$coralHttp/register" -ContentType 'application/json' -Body $registerBody | Out-Null

    $target = "$machine/service/@$worker"
    $submission = (& $node $cli request $target 'complete the smoke lifecycle' --harness service --session smoke 2>&1 | Out-String) | ConvertFrom-Json
    $queued = Wait-ForPhase $submission.requestId @('queued', 'failed')
    if ($queued.phase -ne 'queued') { throw "request did not queue: $($queued.failureCode)" }

    & $node $cli accept $submission.requestId --harness service --session $worker | Out-Null
    $accepted = Wait-ForPhase $submission.requestId @('accepted', 'failed')
    if ($accepted.phase -ne 'accepted') { throw "request was not accepted: $($accepted.failureCode)" }

    & $node $cli complete $submission.requestId 'smoke lifecycle complete' --harness service --session $worker | Out-Null
    $completed = Wait-ForPhase $submission.requestId @('completed', 'failed')
    if ($completed.phase -eq 'completed' -and $completed.result -eq 'smoke lifecycle complete') {
        Write-Host '  [PASS] queued -> accepted -> completed'
    } else {
        Write-Host "  [FAIL] phase=$($completed.phase) code=$($completed.failureCode)"
        $failed = $true
    }
} catch {
    Write-Host "  [FAIL] lifecycle round-trip errored: $_"
    $failed = $true
} finally {
    try {
        $deregisterBody = @{ harness = 'service'; session = $worker } | ConvertTo-Json
        Invoke-RestMethod -Method Post -Uri "$coralHttp/deregister" -ContentType 'application/json' -Body $deregisterBody | Out-Null
    } catch {}
}

Write-Host "`n=== Summary ==="
if ($failed) {
    Write-Host 'FAILED'
    exit 1
}
Write-Host 'PASSED'
