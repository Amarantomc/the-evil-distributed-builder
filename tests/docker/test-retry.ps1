param(
    [string]$Image = "evil-builder:latest",
    [string]$Network = "ci-net",
    [string]$Gateway = "ci-gateway",
    [string]$Head = "ray-head",
    [string]$Worker1 = "ray-worker-1",
    [string]$Worker2 = "ray-worker-2"
)

$ErrorActionPreference = "Stop"

function Invoke-GatewayCli([string[]]$Arguments) {
    $output = & docker exec $Gateway python -m gateway.cli @Arguments
    if ($LASTEXITCODE -ne 0 -and $Arguments[0] -ne "status") {
        throw "gateway.cli $($Arguments -join ' ') failed: $output"
    }
    return ($output -join "`n")
}

function Get-JobStatus([string]$JobId) {
    $raw = Invoke-GatewayCli @("status", $JobId)
    return ($raw | ConvertFrom-Json)
}

function Wait-Job([string]$JobId, [int]$TimeoutSeconds = 120) {
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    do {
        $status = Get-JobStatus $JobId
        if ($status.state -in @("SUCCEEDED", "FAILED_TASK", "FAILED_INFRA", "CANCELLED") -and
            -not $status.retrying) {
            return $status
        }
        Start-Sleep -Seconds 1
    } while ((Get-Date) -lt $deadline)
    throw "Job $JobId did not finish within $TimeoutSeconds seconds"
}

Write-Host "Checking the gateway and initial worker..."
$null = Invoke-GatewayCli @("ping", "--n", "1")
$containers = (& docker ps --format "{{.Names}}") -join "`n"
if ($containers -notmatch "(?m)^$([regex]::Escape($Worker1))$") {
    throw "Container $Worker1 must be running"
}
$workerHostname = (& docker inspect --format "{{.Config.Hostname}}" $Worker1).Trim()
if ($workerHostname -ne $Worker1) {
    throw "Recreate $Worker1 with --hostname=$Worker1 so Ray retains a useful node name after it dies"
}
if ($containers -match "(?m)^$([regex]::Escape($Worker2))$") {
    throw "Stop/remove $Worker2 first; the first attempt must only have $Worker1 available"
}

Write-Host "Submitting a long task while $Worker1 is the only worker..."
$jobId = (Invoke-GatewayCli @("submit", "sleep 30; echo recovered")).Trim()
Start-Sleep -Seconds 4
Write-Host "Killing $Worker1 during the task..."
& docker kill $Worker1 | Out-Null
if ($LASTEXITCODE -ne 0) { throw "Could not kill $Worker1" }

Write-Host "Starting $Worker2 so the retry can run on a different node..."
& docker run -d --name $Worker2 --hostname=$Worker2 --network $Network --shm-size=1g --cpus=2 --memory=2g `
    -e NODE_NAME=$Worker2 $Image ray start --address="$Head`:6379" --num-cpus=2 --block | Out-Null
if ($LASTEXITCODE -ne 0) { throw "Could not start $Worker2" }

$recovered = Wait-Job $jobId
if ($recovered.state -ne "SUCCEEDED") {
    throw "Worker failure job ended in $($recovered.state): $($recovered | ConvertTo-Json -Depth 8)"
}
if ($recovered.attempts.Count -lt 2) { throw "Expected at least two recorded attempts" }
if ($recovered.attempts[0].cause -ne "WORKER") {
    throw "Expected first cause WORKER, got $($recovered.attempts[0].cause)"
}
if ($recovered.attempts[-1].cause -ne "NONE") {
    throw "Expected successful final attempt, got $($recovered.attempts[-1].cause)"
}
if ($recovered.attempts[0].node -eq $recovered.attempts[-1].node) {
    throw "Retry ran on the same node ($($recovered.attempts[0].node))"
}
if ($recovered.attempts[0].node -ne $Worker1) {
    throw "Expected first failed node to be $Worker1, got $($recovered.attempts[0].node)"
}
Write-Host "PASS worker retry: $($recovered.attempts[0].node) -> $($recovered.attempts[-1].node)"
Write-Host ($recovered.attempts | ConvertTo-Json -Depth 5)

Write-Host "Checking that exit 1 is not retried..."
$taskJobId = (Invoke-GatewayCli @("submit", "exit 1")).Trim()
$taskFailure = Wait-Job $taskJobId
if ($taskFailure.state -ne "FAILED_TASK" -or $taskFailure.attempts.Count -ne 1 -or
    $taskFailure.attempts[0].cause -ne "TASK") {
    throw "Expected one TASK attempt and FAILED_TASK: $($taskFailure | ConvertTo-Json -Depth 8)"
}
Write-Host "PASS exit 1 is not retried"
