<#
Starts the project stack in stages and checks all 8 services.
Exit code 0 = everything requested is ready; 1 = a check failed.

  .\scripts\start_stack.ps1                      # all 8 services
  .\scripts\start_stack.ps1 -Groups kafka,hdfs,spark   # subset, for low-memory machines
#>
[CmdletBinding()]
param(
    # Rebuild the Spark image (needed after editing docker/spark/Dockerfile).
    [switch]$Build,
    [string[]]$Groups = @('kafka', 'hdfs', 'spark', 'search'),
    [double]$MinFreeGB = 1.0,
    [string]$MemoryCsv = ''
)

$ErrorActionPreference = 'Continue'
. "$PSScriptRoot\common.ps1"
Set-Location $RepoRoot

# "powershell -File" passes "kafka,hdfs" as one string.
$Groups = @($Groups | ForEach-Object { $_ -split ',' } | Where-Object { $_ })

$groupServices = [ordered]@{
    kafka  = @('zookeeper', 'kafka')
    hdfs   = @('namenode', 'datanode')
    spark  = @('spark-master', 'spark-worker')
    search = @('elasticsearch', 'kibana')
}

$checks = @{
    'zookeeper'     = { $null = docker compose exec -T zookeeper cub zk-ready localhost:2181 5 2>&1; $LASTEXITCODE -eq 0 }
    'kafka'         = { $null = docker compose exec -T kafka kafka-broker-api-versions --bootstrap-server kafka:29092 2>&1; $LASTEXITCODE -eq 0 }
    'namenode'      = { (docker compose exec -T namenode hdfs dfsadmin -safemode get 2>&1) -match 'OFF' }
    'datanode'      = { (docker compose exec -T namenode hdfs dfsadmin -report 2>&1) -match 'Live datanodes \(1\)' }
    'spark-master'  = { (Invoke-RestMethod http://localhost:8080/json/ -TimeoutSec 5).status -eq 'ALIVE' }
    'spark-worker'  = { (Invoke-RestMethod http://localhost:8080/json/ -TimeoutSec 5).aliveworkers -ge 1 }
    'elasticsearch' = { @('green', 'yellow') -contains (Invoke-RestMethod http://localhost:9200/_cluster/health -TimeoutSec 5).status }
    'kibana'        = { (Invoke-RestMethod http://localhost:5601/api/status -TimeoutSec 5).status.overall.state -eq 'green' }
}

$free = Get-FreeRamGB
Write-Host "Free RAM before start: $free GB"
if ($free -lt $MinFreeGB) {
    Write-Host "[FAIL] Less than $MinFreeGB GB free. Close some applications or start fewer -Groups."
    exit 1
}

$sampler = $null
if ($MemoryCsv) { $sampler = Start-MemorySampler $MemoryCsv }
$failed = @()

try {
    foreach ($g in $groupServices.Keys) {
        if ($Groups -notcontains $g) { continue }
        $svc = $groupServices[$g]
        Write-Host "Starting group '$g': $($svc -join ', ')"
        if ($g -eq 'spark' -and $Build) {
            docker compose up -d --build --no-deps $svc
        } else {
            docker compose up -d --no-deps $svc
        }
        if ($LASTEXITCODE -ne 0) { $failed += $svc; break }
        foreach ($s in $svc) {
            if (-not (Wait-Until $s $checks[$s] 240)) { $failed += $s }
        }
        $oom = Get-OomKilledContainers
        if ($oom) { Write-Host "[FAIL] OOM-killed: $oom"; $failed += 'oom'; break }
        $free = Get-FreeRamGB
        Write-Host "  Free RAM now: $free GB"
        if ($free -lt 0.3) { Write-Host '[FAIL] Host is nearly out of memory, stopping here.'; $failed += 'memory'; break }
        if ($failed.Count -gt 0) { break }
    }

    if ($Groups -contains 'spark' -and $failed.Count -eq 0) {
        Write-Host 'Network checks from the Spark container:'
        $targets = @()
        if ($Groups -contains 'kafka') { $targets += 'kafka 29092' }
        if ($Groups -contains 'hdfs') { $targets += 'namenode 9000' }
        if ($Groups -contains 'search') { $targets += 'elasticsearch 9200' }
        foreach ($t in $targets) {
            $h, $p = $t -split ' '
            Invoke-InService spark-master "timeout 5 bash -c '</dev/tcp/$h/$p'"
            if ($LASTEXITCODE -eq 0) { Write-Host "  [OK]   spark-master -> ${h}:$p" }
            else { Write-Host "  [FAIL] spark-master -> ${h}:$p"; $failed += "net-$h" }
        }
    }
}
finally {
    if ($sampler) { Stop-Job $sampler; Remove-Job $sampler }
}

Write-Host ''
Write-Host 'Service status:'
docker compose ps -a --format 'table {{.Service}}\t{{.Image}}\t{{.Status}}'
if ($failed.Count -gt 0) {
    Write-Host "FAILED: $($failed -join ', ')"
    exit 1
}
Write-Host "All requested services are ready ($($Groups -join ', '))."
exit 0
