param(
    [string]$Gateway = "ci-gateway",
    [string[]]$Workers = @("ray-worker-1", "ray-worker-2"),
    [int]$TimeoutSeconds = 60
)

$ErrorActionPreference = "Stop"

function Invoke-GatewayCli([string[]]$Arguments) {
    $output = & docker exec $Gateway python -m gateway.cli @Arguments
    if ($LASTEXITCODE -ne 0) {
        throw "gateway.cli $($Arguments -join ' ') failed: $($output -join "`n")"
    }
    return ($output -join "`n")
}

function Get-JobStatus([string]$JobId) {
    $raw = Invoke-GatewayCli @("status", $JobId)
    return ($raw | ConvertFrom-Json)
}

function Wait-Job([string]$JobId) {
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    do {
        $status = Get-JobStatus $JobId
        if ($status.state -in @("SUCCEEDED", "FAILED_TASK", "FAILED_INFRA", "CANCELLED") -and
            -not $status.retrying) {
            return $status
        }
        Start-Sleep -Milliseconds 300
    } while ((Get-Date) -lt $deadline)
    throw "Job $JobId did not finish in ${TimeoutSeconds}s"
}

$running = (& docker ps --format "{{.Names}}") -join "`n"
if ($Workers.Count -lt 2) { throw "Pass at least two worker names in -Workers" }
foreach ($worker in $Workers) {
    if ($running -notmatch "(?m)^$([regex]::Escape($worker))$") {
        throw "Worker container '$worker' must be running. Found: $running"
    }
}

# Confirm Ray itself can schedule tasks on both workers before testing the DAG.
$ping = (Invoke-GatewayCli @("ping", "--n", "20") | ConvertFrom-Json)
foreach ($worker in $Workers) {
    if (-not $ping.task_distribution.PSObject.Properties[$worker]) {
        throw "Ray ping did not observe $worker. Distribution: $($ping.task_distribution | ConvertTo-Json -Compress)"
    }
}

$pipeline = (Resolve-Path "tests/docker/dag-artifact-transfer.yaml").Path
$containerPipeline = "/tmp/dag-artifact-transfer.yaml"
& docker cp $pipeline "${Gateway}:${containerPipeline}" | Out-Null
if ($LASTEXITCODE -ne 0) { throw "Could not copy the pipeline into $Gateway" }

$buildWorker = $Workers[0]
$testWorker = $Workers[1]
Write-Host "Pinning build to $buildWorker and test to $testWorker..."
$jobId = (Invoke-GatewayCli @(
    "submit", "-f", $containerPipeline,
    "--pin", "build=$buildWorker", "--pin", "test=$testWorker"
)).Trim()
$status = Wait-Job $jobId

if ($status.state -ne "SUCCEEDED") {
    throw "DAG artifact transfer failed: $($status | ConvertTo-Json -Depth 10)"
}

$build = $status.tasks | Where-Object id -eq "build" | Select-Object -First 1
$test = $status.tasks | Where-Object id -eq "test" | Select-Object -First 1
if (-not $build -or -not $test) {
    throw "Expected build and test task states: $($status | ConvertTo-Json -Depth 10)"
}
if ($build.state -ne "SUCCEEDED" -or $test.state -ne "SUCCEEDED") {
    throw "Both DAG tasks must succeed: $($status | ConvertTo-Json -Depth 10)"
}
if ($build.node -ne $buildWorker -or $test.node -ne $testWorker) {
    throw "Node pin was not respected. Expected $buildWorker -> $testWorker; got $($build.node) -> $($test.node)"
}
$jobId = $status.job_id
$downloadPath = "/tmp/dag-artifact-$jobId-builder.txt"
$download = Invoke-GatewayCli @(
    "artifacts", "get", $jobId, "build", "out/builder.txt", "--output", $downloadPath
)
$hostDownload = Join-Path $env:TEMP "dag-artifact-$jobId-builder.txt"
& docker cp "${Gateway}:${downloadPath}" $hostDownload | Out-Null
if ($LASTEXITCODE -ne 0) { throw "Could not copy the downloaded artifact to the host" }
$downloadedNode = (Get-Content -Raw $hostDownload).Trim()

if ($downloadedNode -ne $build.node) {
    throw "Downloaded artifact says '$downloadedNode', but build ran on '$($build.node)'"
}
if ($build.node -eq $test.node) {
    throw "Expected distinct workers, got $($build.node) for both tasks"
}

Write-Host "PASS: DAG build -> test transferred out/ across workers ($($build.node) -> $($test.node))."
Write-Host "PASS: ci artifacts get downloaded the build artifact: $downloadedNode"
Write-Host "Host copy: $hostDownload"
Write-Host "Verified job: $jobId"
