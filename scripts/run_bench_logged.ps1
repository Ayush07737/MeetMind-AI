# MeetMind AI -- Logged ASR Latency & Stability Benchmark Runner (Q-0f F1)
# Executes scripts/asr_latency_bench.py, piping output through Tee-Object to a timestamped log
# and writing a corresponding timestamped machine-readable JSON artifact.
# Refuses to overwrite any existing log or JSON file.

param(
    [string]$Mode = "stats",
    [string]$Region = "in",
    [double]$Minutes = 30.0,
    [switch]$Yes,
    [string]$Provider = "deepgram",
    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]]$ExtraArgs
)

$ErrorActionPreference = "Stop"

$timestamp = Get-Date -Format "yyyyMMdd_HHmmss"
$logPath = "logs/bench_${Mode}_${Region}_${timestamp}.log"
$jsonPath = "logs/bench_${Mode}_${Region}_${timestamp}.json"

if (Test-Path $logPath) {
    throw "Target log path already exists: $logPath"
}
if (Test-Path $jsonPath) {
    throw "Target JSON path already exists: $jsonPath"
}

# Verify Redis is reachable on 127.0.0.1:6379 before launching benchmark
$redisAlive = Test-NetConnection -ComputerName 127.0.0.1 -Port 6379 -InformationLevel Quiet
if (-not $redisAlive) {
    Write-Host "[WARNING] Redis is not reachable at 127.0.0.1:6379. Attempting to start meetmind-redis container..."
    docker start meetmind-redis 2>&1 | Out-Null
    Start-Sleep -Seconds 2
    $redisAlive = Test-NetConnection -ComputerName 127.0.0.1 -Port 6379 -InformationLevel Quiet
    if (-not $redisAlive) {
        throw "Redis is not running on 127.0.0.1:6379. Please start Redis with: docker start meetmind-redis"
    }
}

$benchArgs = @(
    "scripts/asr_latency_bench.py",
    "--mode", $Mode,
    "--region", $Region,
    "--minutes", $Minutes.ToString(),
    "--provider", $Provider,
    "--json-out", $jsonPath
)
if ($Yes) {
    $benchArgs += "--yes"
}
if ($ExtraArgs) {
    $benchArgs += $ExtraArgs
}

$cmdDisplay = $benchArgs -join ' '
Write-Output "================================================================================"
Write-Output "MEETMIND AI -- LOGGED BENCHMARK RUNNER (Q-0f F1)"
Write-Output "Target Log Path:  $logPath"
Write-Output "Target JSON Path: $jsonPath"
Write-Output "Command: uv run python $cmdDisplay"
Write-Output "================================================================================"

# Execute benchmark with live console streaming + Tee-Object capture
# Temporarily set ErrorActionPreference to Continue so stderr from external tools (uv/python)
# flows through the pipeline without PowerShell 5.1 aborting on NativeCommandError.
$origEap = $ErrorActionPreference
$ErrorActionPreference = "Continue"
try {
    uv run python $benchArgs 2>&1 | Tee-Object -FilePath $logPath
    $benchExitCode = $LASTEXITCODE
} finally {
    $ErrorActionPreference = $origEap
}

Write-Output ""
Write-Output "================================================================================"
Write-Output "[BENCHMARK RUN COMPLETE]"
if (Test-Path $logPath) {
    $resolvedLog = (Get-Item $logPath).FullName
    Write-Output "[RECORDED LOG ARTIFACT]:  $resolvedLog"
}
if (Test-Path $jsonPath) {
    $resolvedJson = (Get-Item $jsonPath).FullName
    Write-Output "[RECORDED JSON ARTIFACT]: $resolvedJson"
} else {
    Write-Output "[WARNING] JSON artifact was not written (run aborted or preflight failed)."
}
Write-Output "================================================================================"

if ($benchExitCode -ne 0) {
    exit $benchExitCode
}
