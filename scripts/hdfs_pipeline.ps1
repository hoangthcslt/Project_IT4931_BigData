# HDFS storage pipeline: replication check, raw load, curated Parquet, engine comparison,
# Kafka -> HDFS streaming with restart tests. Windows PowerShell 5.1, ASCII only.
# Needs: scripts\start_stack.ps1 -Groups kafka,hdfs,spark
[CmdletBinding()]
param(
    # replication, raw, curated, compare, stream (comma list) or all
    [string[]]$Stage = @('all'),
    # Do not point this at docs\storage\evidence unless you want to overwrite saved evidence.
    [string]$EvidenceDir = (Join-Path $env:TEMP 'mta-task2'),
    # Deletes /mta/stream (stream output and checkpoint) before the streaming test.
    [switch]$ResetStream,
    # Keeps a cleaning run whose HDFS output already has _SUCCESS.
    [switch]$Resume,
    # Runs the cleaning job two more times and compares all outputs (adds over an hour).
    [switch]$CheckDeterminism,
    # Extra events published for each restart test (they stay in Kafka).
    [int]$Events = 60000
)

$ErrorActionPreference = 'Continue'
. (Join-Path $PSScriptRoot 'common.ps1')
Set-Location $script:RepoRoot
New-Item -ItemType Directory -Force $EvidenceDir | Out-Null
$EvidenceDir = (Resolve-Path $EvidenceDir).Path
$Stage = $Stage -split ',' | ForEach-Object { $_.Trim() } | Where-Object { $_ }
$known = @('all', 'replication', 'raw', 'curated', 'compare', 'stream')
foreach ($s in $Stage) { if ($known -notcontains $s) { Write-Host "Unknown stage: $s"; exit 1 } }
function Test-Stage { param([string]$Name) ($Stage -contains 'all') -or ($Stage -contains $Name) }

$topic = 'mta-turnstile-stream'
$curatedRoot = 'hdfs://namenode:9000/mta/curated'
$logDir = '/tmp/work/task2'
$pyPath = '/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/opt/project'
$submit = "/opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master " +
          "--driver-memory 1g --executor-memory 1g --conf spark.executorEnv.PYTHONPATH=$pyPath " +
          "--conf spark.ui.showConsoleProgress=false"

$timingFile = Join-Path $EvidenceDir 'timings.csv'
'step,seconds' | Out-File -FilePath $timingFile -Encoding ascii
$total = [Diagnostics.Stopwatch]::StartNew()
function Add-Timing {
    param([string]$Step, $Watch)
    "$Step,$([int]$Watch.Elapsed.TotalSeconds)" | Out-File -FilePath $timingFile -Append -Encoding ascii
}

function Fail { param([string]$Message) Write-Host "[FAIL] $Message"; if ($sampler) { Stop-Job $sampler; Remove-Job $sampler }; exit 1 }

function Invoke-Job {
    # spark-submit in spark-master; stdout is returned and saved, stderr goes to a log in the container.
    param([string]$Name, [string]$Arguments, [string]$SaveAs)
    Write-Host "== $Name"
    $watch = [Diagnostics.Stopwatch]::StartNew()
    $out = Invoke-InService spark-master "mkdir -p $logDir && cd /opt/project && $submit $Arguments 2>$logDir/$Name.log"
    $code = $LASTEXITCODE
    if ($SaveAs) { $out | Save-Utf8 (Join-Path $EvidenceDir $SaveAs) | Write-Host } else { $out | Write-Host }
    if ($code -ne 0) {
        Invoke-InService spark-master "tail -40 $logDir/$Name.log" | Write-Host
        Fail "$Name exited with code $code"
    }
    Add-Timing "job $Name" $watch
}

function Invoke-Hdfs {
    param([string]$Arguments)
    docker compose exec -T namenode bash -c "hdfs $Arguments 2>&1"
}

function Get-EndOffset {
    $sum = 0
    foreach ($l in (docker compose exec -T kafka kafka-get-offsets --bootstrap-server kafka:29092 --topic $topic)) {
        if ($l -match ':(\d+)$') { $sum += [int]$Matches[1] }
    }
    $sum
}

$sampler = Start-MemorySampler (Join-Path $EvidenceDir 'memory_samples.csv')
Write-Host ("Free host RAM: {0} GB" -f (Get-FreeRamGB))

if (Test-Stage 'replication') {
    $stageWatch = [Diagnostics.Stopwatch]::StartNew()
    Write-Host '== replication: set every existing file to 1 replica (nothing is deleted)'
    Invoke-Hdfs 'dfs -setrep -w 1 / > /dev/null' | Write-Host
    $fsck = Invoke-Hdfs 'fsck /'
    $fsck | Save-Utf8 (Join-Path $EvidenceDir 'replication_fsck_all.txt') | Out-Null
    $fsck | Select-String 'Under-replicated|Average block replication|Missing|Corrupt|HEALTHY' | ForEach-Object { Write-Host $_.Line }
    if (-not ($fsck -match 'Under-replicated blocks:\s+0 ')) { Fail 'under-replicated blocks remain' }
    Add-Timing 'stage replication' $stageWatch
}

if (Test-Stage 'raw') {
    $stageWatch = [Diagnostics.Stopwatch]::StartNew()
    Invoke-Job 'load_raw' '/opt/project/src/storage/load_raw.py' 'load_raw.json'
    Invoke-Hdfs 'dfs -ls /mta/raw' | Save-Utf8 (Join-Path $EvidenceDir 'hdfs_raw_ls.txt') | Out-Null
    Invoke-Hdfs 'dfs -du -s /mta/raw' | Save-Utf8 (Join-Path $EvidenceDir 'hdfs_raw_du.txt') | Write-Host
    Add-Timing 'stage raw' $stageWatch
}

if (Test-Stage 'curated') {
    $stageWatch = [Diagnostics.Stopwatch]::StartNew()
    $job = "/opt/project/src/batch/clean_turnstile.py --engine spark " +
           "--input 'hdfs://namenode:9000/mta/raw/turnstile_*.txt' " +
           "--locations /opt/project/data/archive/MTA_StationLocations.csv"
    # One run by default. With -CheckDeterminism two more follow; run3 uses another shuffle
    # partition count to provoke order-dependent behaviour.
    $runs = @(, @('run1', ''))
    if ($CheckDeterminism) { $runs += @(, @('run2', '')); $runs += @(, @('run3', '--conf spark.sql.shuffle.partitions=37')) }
    foreach ($run in $runs) {
        $name = $run[0]
        docker compose exec -T namenode hdfs dfs -test -e /mta/curated/turnstile_job_$name/_SUCCESS
        if ($Resume -and $LASTEXITCODE -eq 0) {
            Write-Host "== clean_$name skipped (-Resume, output is complete)"
        } else {
            $saved = $submit
            $submit = "$saved $($run[1])"
            Invoke-Job "clean_$name" "$job --output-parquet $curatedRoot/turnstile_job_$name --baseline-output $logDir/baseline_$name.json"
            $submit = $saved
        }
        Invoke-Job "stats_$name" "/opt/project/src/storage/curated.py stats --input $curatedRoot/turnstile_job_$name" "stats_$name.json"
    }
    foreach ($other in ($runs | Select-Object -Skip 1 | ForEach-Object { $_[0] })) {
        Invoke-Job "diff_$other" "/opt/project/src/storage/curated.py diff --input $curatedRoot/turnstile_job_run1 --other $curatedRoot/turnstile_job_$other" "diff_run1_$other.json"
    }
    Invoke-Job 'compact' "/opt/project/src/storage/curated.py compact --input $curatedRoot/turnstile_job_run1 --output $curatedRoot/turnstile" 'compact.json'
    Invoke-Job 'stats_curated' "/opt/project/src/storage/curated.py stats --input $curatedRoot/turnstile" 'stats_curated.json'
    Invoke-Hdfs 'dfs -ls /mta/curated/turnstile /mta/curated/turnstile/year_month=2016-01' | Save-Utf8 (Join-Path $EvidenceDir 'hdfs_curated_ls.txt') | Write-Host
    Invoke-Hdfs 'dfs -du /mta/curated' | Save-Utf8 (Join-Path $EvidenceDir 'hdfs_curated_du.txt') | Write-Host
    Add-Timing 'stage curated' $stageWatch
}

if (Test-Stage 'compare') {
    $stageWatch = [Diagnostics.Stopwatch]::StartNew()
    Write-Host '== compare: local engine against the Spark job (runs on the host, a few minutes)'
    $stats = Join-Path $EvidenceDir 'stats_curated.json'
    if (-not (Test-Path $stats)) { Fail "$stats not found, run -Stage curated with the same -EvidenceDir" }
    $out = python src\storage\compare_engines.py --spark-stats $stats
    $code = $LASTEXITCODE
    $out | Save-Utf8 (Join-Path $EvidenceDir 'compare_engines.json') | Write-Host
    if ($code -ne 0) { Fail 'the rule emulation does not reproduce both engines' }
    Add-Timing 'stage compare' $stageWatch
}

if (Test-Stage 'stream') {
    $stageWatch = [Diagnostics.Stopwatch]::StartNew()
    $stream = '/opt/project/src/storage/stream_to_hdfs.py'
    $streamCount = 0

    function Start-Stream {
        # Waits until the job has started, because it removes an old stop file while starting.
        # -NoWait is for the kill test: its watcher has to be running while the first batches run.
        param([int]$MaxOffsets, [switch]$NoWait)
        $script:streamCount++
        $log = "$logDir/stream_$($script:streamCount).log"
        docker compose exec -d spark-master bash -c "mkdir -p $logDir && cd /opt/project && $submit $stream --max-offsets-per-trigger $MaxOffsets > $log 2>&1"
        Write-Host "   stream submitted (log $log in spark-master)"
        if (-not $NoWait) {
            $up = Wait-Until 'stream job started' { [bool](Invoke-InService spark-master "grep -s 'stream started' $log || true") } 120
            if (-not $up) { Invoke-InService spark-master "tail -30 $log" | Write-Host; Fail 'stream job did not start' }
        }
    }
    function Test-StreamRunning {
        $p = Invoke-InService spark-master 'pgrep -f [s]tream_to_hdfs.py || true'
        [bool]$p
    }
    function Get-State {
        $json = Invoke-InService spark-master "cd /opt/project && python3 -c 'import json; from src.storage.hdfs_util import checkpoint_state as c; print(json.dumps(c(\`"/mta/stream/checkpoint\`", \`"$topic\`")))'"
        ($json -join '') | ConvertFrom-Json
    }
    function Wait-Caught-Up {
        $end = Get-EndOffset
        if (-not (Wait-Until "committed offset reaches $end" { (Get-State).committed_end_offset -eq $end } 300)) {
            Fail 'stream did not catch up'
        }
    }
    function Stop-Stream {
        Invoke-Hdfs 'dfs -mkdir -p /mta/stream/_control' | Out-Null
        Invoke-Hdfs 'dfs -touchz /mta/stream/_control/stop' | Out-Null
        if (-not (Wait-Until 'driver exits after stop file' { -not (Test-StreamRunning) } 120)) { Fail 'graceful stop failed' }
    }
    function Publish-Events {
        param([int]$Count)
        $before = Get-EndOffset
        Invoke-InService spark-master ("mkdir -p $logDir && cd $logDir && python3 /opt/project/src/ingestion/kafka_producer.py " +
            "--bootstrap-servers kafka:29092 --input /opt/project/data/archive/TurnstileData/turnstile_160102.txt " +
            "--locations /opt/project/data/archive/MTA_StationLocations.csv --max-events $Count --rate 0 > producer.log 2>&1")
        $after = Get-EndOffset
        Write-Host "   published: kafka end offset $before -> $after"
        if ($after -le $before) { Fail 'producer did not add events' }
    }
    $results = New-Object System.Collections.Generic.List[string]
    function Add-Result {
        param([string]$Text)
        $results.Add(('{0}  {1}' -f (Get-Date -Format 'HH:mm:ss'), $Text))
        Write-Host "   $Text"
    }
    function Format-State { param($s) "planned batch $($s.last_planned_batch) (end $($s.planned_end_offset)), committed batch $($s.last_committed_batch) (end $($s.committed_end_offset))" }

    if (Test-StreamRunning) { Fail 'a stream_to_hdfs driver is already running' }
    if ($ResetStream) { Invoke-Hdfs 'dfs -rm -r -f -skipTrash /mta/stream' | Write-Host }
    Invoke-Hdfs 'dfs -rm -f /mta/stream/_control/stop' | Out-Null
    docker compose exec -T kafka kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic $topic --partitions 1 --replication-factor 1 | Out-Null
    if ((Get-EndOffset) -eq 0) { Publish-Events $Events }
    $previous = (Get-State).committed_end_offset
    if ($previous -gt (Get-EndOffset)) {
        Fail "checkpoint is at offset $previous but Kafka ends at $(Get-EndOffset) (topic was recreated). Rerun with -ResetStream"
    }

    Write-Host '== stream run 1 (earliest)'
    Start-Stream 10000
    Wait-Caught-Up
    Add-Result "run 1 caught up: $(Format-State (Get-State))"

    Write-Host '== restart test 1: graceful stop'
    Stop-Stream
    Add-Result "graceful stop: $(Format-State (Get-State))"
    Publish-Events $Events
    Start-Stream 10000
    Wait-Caught-Up
    Add-Result "restart after graceful stop caught up: $(Format-State (Get-State))"
    Stop-Stream

    Write-Host '== restart test 2: kill -9 the driver while a batch is running'
    Publish-Events $Events
    Start-Stream 10000 -NoWait
    $kill = Invoke-InService spark-master 'cd /opt/project && python3 src/storage/kill_mid_batch.py'
    $killCode = $LASTEXITCODE
    $kill | Save-Utf8 (Join-Path $EvidenceDir 'kill_mid_batch.json') | Write-Host
    if ($killCode -ne 0) { Fail 'the driver was not killed in the middle of a batch' }
    Start-Sleep -Seconds 10
    if (Test-StreamRunning) { Fail 'driver still running after kill' }
    Add-Result "after kill: $(Format-State (Get-State))"
    Start-Stream 10000
    Wait-Caught-Up
    Add-Result "restart after kill caught up: $(Format-State (Get-State))"
    Stop-Stream

    $results | Save-Utf8 (Join-Path $EvidenceDir 'stream_restarts.txt') | Out-Null
    Invoke-Job 'verify_stream' '/opt/project/src/storage/verify_stream.py' 'verify_stream.json'
    Invoke-Hdfs 'dfs -ls /mta/stream/raw /mta/stream/raw/_spark_metadata /mta/stream/checkpoint' |
        Save-Utf8 (Join-Path $EvidenceDir 'hdfs_stream_ls.txt') | Out-Null
    Invoke-Hdfs 'dfs -du -s /mta/stream/raw /mta/stream/checkpoint' | Save-Utf8 (Join-Path $EvidenceDir 'hdfs_stream_du.txt') | Write-Host
    # Per-file detail for the stream data and checkpoint only; /mta has too many files for that.
    Invoke-Hdfs 'fsck /mta/stream -files -blocks' | Save-Utf8 (Join-Path $EvidenceDir 'replication_fsck_stream.txt') | Out-Null
    $fsck = Invoke-Hdfs 'fsck /mta'
    $fsck | Save-Utf8 (Join-Path $EvidenceDir 'replication_fsck_mta.txt') | Out-Null
    $fsck | Select-String 'Under-replicated blocks|Average block replication|HEALTHY' | ForEach-Object { Write-Host $_.Line }
    if (-not ($fsck -match 'Under-replicated blocks:\s+0 ')) { Fail 'under-replicated blocks under /mta' }
    Add-Timing 'stage stream' $stageWatch
}

Add-Timing 'total' $total
Stop-Job $sampler; Remove-Job $sampler
Show-PeakMemory (Join-Path $EvidenceDir 'memory_samples.csv')
$oom = Get-OomKilledContainers
if ($oom) { Write-Host "[FAIL] OOM killed: $oom"; exit 1 }
Write-Host '[OK] all requested stages passed'
exit 0
