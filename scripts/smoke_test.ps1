<#
End-to-end smoke test: existing producer -> Kafka -> existing stream_processor.py (--engine spark)
-> Elasticsearch -> Kibana. Run scripts\start_stack.ps1 first.

Exit code 0 = Kafka offsets grew, Elasticsearch documents grew and Kibana answered.
Late/dropped events are reported, not treated as a failure.
The Spark checkpoint of this test is deleted on HDFS before each run so runs are repeatable.
Do not run this against a stream job whose checkpoint you want to keep.
#>
[CmdletBinding()]
param(
    [int]$Events = 5000,
    [int]$Rate = 1000,
    [int]$TimeoutSec = 420,
    [string]$EvidenceDir = '',
    [string]$MemoryCsv = '',
    # Delete the two smoke-test indices first, so the counts describe this run only.
    [switch]$ResetIndices
)

$ErrorActionPreference = 'Continue'
. "$PSScriptRoot\common.ps1"
Set-Location $RepoRoot
if (-not $EvidenceDir) { $EvidenceDir = Join-Path $RepoRoot 'docs\storage\evidence' }
New-Item -ItemType Directory -Force $EvidenceDir | Out-Null

$topic = 'mta-turnstile-stream'
$index = 'mta-realtime-flow'
$checkpoint = '/user/spark/data/processed/spark_checkpoint'
$fail = @()

function Get-EndOffset {
    $lines = docker compose exec -T kafka kafka-get-offsets --bootstrap-server kafka:29092 --topic $topic
    $sum = 0
    foreach ($l in $lines) { if ($l -match ':(\d+)$') { $sum += [int]$Matches[1] } }
    $sum
}

function Get-DocCount {
    param([string]$Name)
    try {
        $null = Invoke-RestMethod -Method Post "http://localhost:9200/$Name/_refresh"
        (Invoke-RestMethod "http://localhost:9200/$Name/_count").count
    } catch { 0 }
}

function Stop-StreamJob {
    $null = docker compose exec -T spark-master bash -c 'pkill -f stream_processor.py'
}

$sampler = $null
if ($MemoryCsv) { $sampler = Start-MemorySampler $MemoryCsv }

try {
    Write-Host "Free RAM: $(Get-FreeRamGB) GB"
    Stop-StreamJob

    Write-Host '1. Topic, checkpoint and Elasticsearch indices'
    docker compose exec -T kafka kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic $topic --partitions 1 --replication-factor 1
    docker compose exec -T namenode hdfs dfs -rm -r -f $checkpoint
    if ($ResetIndices) {
        foreach ($i in @($index, 'mta-congestion-alerts')) {
            try { $null = Invoke-RestMethod -Method Delete "http://localhost:9200/$i" } catch {}
        }
    }
    Invoke-InService spark-master 'cd /tmp/work && python3 /opt/project/src/serving/es_indexer.py --init-index --es-host http://elasticsearch:9200'
    if ($LASTEXITCODE -ne 0) { throw 'es_indexer --init-index failed' }

    $offsetBefore = Get-EndOffset
    $flowBefore = Get-DocCount $index
    $alertBefore = Get-DocCount 'mta-congestion-alerts'
    Write-Host "   before: kafka end offset=$offsetBefore, $index=$flowBefore, alerts=$alertBefore"

    Write-Host '2. Start the existing stream_processor.py (--engine spark)'
    $submit = 'cd /tmp/work && /opt/spark/bin/spark-submit' +
        ' --master spark://spark-master:7077 --driver-memory 1g --executor-memory 1g --total-executor-cores 2' +
        ' --conf spark.driver.host=spark-master' +
        ' --conf spark.hadoop.fs.defaultFS=hdfs://namenode:9000' +
        ' --conf spark.hadoop.dfs.replication=1' +
        ' --driver-java-options -Dlog4j2.configurationFile=file:/opt/project/scripts/log4j2-smoke.properties' +
        ' /opt/project/src/streaming/stream_processor.py --engine spark' +
        ' --bootstrap-servers kafka:29092 --es-host http://elasticsearch:9200' +
        ' --baseline-json /opt/project/data/processed/station_baseline.json' +
        ' > /tmp/work/stream.log 2>&1'
    docker compose exec -d spark-master bash -c $submit

    $ready = Wait-Until 'stream query registered its starting offsets' {
        $null = docker compose exec -T namenode hdfs dfs -test -e "$checkpoint/sources/0/0" 2>&1
        $LASTEXITCODE -eq 0
    } $TimeoutSec
    if (-not $ready) { throw 'stream job did not start, see stream.log' }

    Write-Host "3. Produce $Events events with the existing producer at $Rate msg/s"
    Invoke-InService spark-master "cd /tmp/work && python3 /opt/project/src/ingestion/kafka_producer.py --bootstrap-servers kafka:29092 --input /opt/project/data/archive/TurnstileData/turnstile_160102.txt --locations /opt/project/data/archive/MTA_StationLocations.csv --max-events $Events --rate $Rate" |
        Save-Utf8 (Join-Path $EvidenceDir 'smoke_producer.txt')
    $offsetAfter = Get-EndOffset
    Write-Host "   kafka end offset: $offsetBefore -> $offsetAfter"
    if (($offsetAfter - $offsetBefore) -ne $Events) { $fail += "kafka offsets grew by $($offsetAfter - $offsetBefore), expected $Events" }

    Write-Host '4. Wait for Spark to consume everything and finish writing'
    $script:lastCount = -1
    $script:stable = 0
    $done = Wait-Until 'all offsets consumed and document count stable' {
        $null = docker compose exec -T spark-master bash -c "grep -A3 endOffset /tmp/work/stream.log | grep -q ': $offsetAfter\b'"
        $consumed = $LASTEXITCODE -eq 0
        $count = Get-DocCount $index
        if ($consumed -and $count -eq $script:lastCount) { $script:stable++ } else { $script:stable = 0 }
        $script:lastCount = $count
        Start-Sleep -Seconds 7
        $script:stable -ge 3
    } $TimeoutSec
    if (-not $done) { $fail += 'stream did not finish in time' }

    $flowAfter = Get-DocCount $index
    $alertAfter = Get-DocCount 'mta-congestion-alerts'
    Write-Host "5. Elasticsearch: $index $flowBefore -> $flowAfter, mta-congestion-alerts $alertBefore -> $alertAfter"
    if ($flowAfter -le $flowBefore) { $fail += 'no new documents in Elasticsearch' }

    $log = docker compose exec -T spark-master cat /tmp/work/stream.log
    $null = $log | Save-Utf8 (Join-Path $EvidenceDir 'smoke_stream.log')
    Stop-StreamJob

    Write-Host '6. Late/dropped event analysis'
    Invoke-InService spark-master "python3 /opt/project/scripts/smoke_analyze.py --log /tmp/work/stream.log --start-offset $offsetBefore --end-offset $offsetAfter" |
        Save-Utf8 (Join-Path $EvidenceDir 'smoke_analysis.json')
    if ($LASTEXITCODE -ne 0) { $fail += 'analysis failed' }

    Write-Host '7. Kibana'
    try {
        $k = Invoke-RestMethod http://localhost:5601/api/status -TimeoutSec 15
        Write-Host "   Kibana $($k.version.number): $($k.status.overall.state)"
        if ($k.status.overall.state -ne 'green') { $fail += 'kibana not green' }
    } catch { $fail += 'kibana did not respond' }

    $oom = Get-OomKilledContainers
    if ($oom) { $fail += "OOM-killed: $oom" }
    Write-Host "Free RAM: $(Get-FreeRamGB) GB"
}
catch {
    $fail += "$_"
    Stop-StreamJob
}
finally {
    if ($sampler) { Stop-Job $sampler; Remove-Job $sampler; Show-PeakMemory $MemoryCsv }
}

if ($fail.Count -gt 0) {
    Write-Host "SMOKE TEST FAILED:"
    $fail | ForEach-Object { Write-Host "  - $_" }
    exit 1
}
Write-Host 'SMOKE TEST PASSED'
exit 0
