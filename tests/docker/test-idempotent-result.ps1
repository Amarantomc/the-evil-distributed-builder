param(
    [string]$Gateway = "ci-gateway",
    [string]$Head = "ray-head"
)

$ErrorActionPreference = "Stop"
$faultEnv = (& docker inspect --format "{{range .Config.Env}}{{println .}}{{end}}" $Head) -join "`n"
if ($faultEnv -notmatch "(?m)^CI_FAULT_DROP_ACK=1$") {
    throw "Start $Head with -e CI_FAULT_DROP_ACK=1; the JobManager actor runs on the head"
}

$pipeline = (Resolve-Path "tests/docker/fault-drop-ack.yaml").Path
& docker cp $pipeline "${Gateway}:/tmp/fault-drop-ack.yaml" | Out-Null
if ($LASTEXITCODE -ne 0) { throw "Could not copy the fault pipeline into $Gateway" }

Write-Host "Submitting a task with the post-commit acknowledgment fault enabled..."
$submit = & docker exec $Gateway python -m gateway.cli submit -f /tmp/fault-drop-ack.yaml
if ($LASTEXITCODE -ne 0) { throw "Submit failed: $submit" }
$jobId = ($submit | Select-Object -First 1).Trim()

$deadline = (Get-Date).AddSeconds(30)
do {
    $raw = & docker exec $Gateway python -m gateway.cli status $jobId
    if ($LASTEXITCODE -ne 0) { throw "Could not read job $jobId status: $raw" }
    $status = ($raw -join "`n") | ConvertFrom-Json
    # FAILED_INFRA is also the visible state during retry backoff. It is only
    # terminal once the retry policy is exhausted (retrying becomes false).
    if ($status.state -in @("SUCCEEDED", "FAILED_TASK") -or
        ($status.state -eq "FAILED_INFRA" -and -not $status.retrying)) { break }
    Start-Sleep -Milliseconds 250
} while ((Get-Date) -lt $deadline)

if ($status.state -ne "SUCCEEDED") {
    throw "Expected SUCCEEDED: $($status | ConvertTo-Json -Depth 8)"
}
if ($status.attempts.Count -ne 2) {
    throw "Expected the lost acknowledgment and recovery to be recorded as two attempts"
}
if ($status.attempts[0].cause -ne "NETWORK" -or -not $status.attempts[1].replayed) {
    throw "Expected NETWORK followed by a replayed committed result: $($status | ConvertTo-Json -Depth 8)"
}
if ($status.attempts[1].replayed_from -ne $status.attempts[0].attempt_id) {
    throw "The replay must point to the attempt that committed the result"
}
$artifactPaths = @($status.artifacts.PSObject.Properties.Name)
if ($artifactPaths.Count -ne 1 -or $artifactPaths[0] -ne "result.txt") {
    throw "Expected exactly one published result artifact"
}
Write-Host "PASS: result committed once, acknowledgment recovery succeeded, and attempts show replay"
Write-Host ($status.attempts | ConvertTo-Json -Depth 5)
