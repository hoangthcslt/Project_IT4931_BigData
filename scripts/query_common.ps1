# Shared by run_queries.ps1 and demo_query.ps1 (Windows PowerShell 5.1, ASCII only).

. (Join-Path $PSScriptRoot 'common.ps1')

$script:Submit = '/opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master ' +
    '--driver-memory 1g --executor-memory 1g --conf spark.ui.showConsoleProgress=false'

function Confirm-QueryServices {
    # Queries need HDFS and Spark only. Starts them if one of them is not running.
    $running = docker compose ps --status running --services 2>$null
    $missing = @('namenode', 'datanode', 'spark-master', 'spark-worker') | Where-Object { $running -notcontains $_ }
    if ($missing) {
        Write-Host "Starting HDFS and Spark (not running: $($missing -join ', '))"
        & (Join-Path $PSScriptRoot 'start_stack.ps1') -Groups hdfs,spark
        if ($LASTEXITCODE -ne 0) { Write-Host '[FAIL] services did not start'; exit 1 }
    }
}

function Invoke-SparkScript {
    # Returns stdout of a spark-submit; on failure prints the end of the log and exits.
    param([string]$Name, [string]$Arguments)
    $log = "/tmp/work/task3/$Name.log"
    $out = Invoke-InService spark-master "mkdir -p /tmp/work/task3 && cd /opt/project && $script:Submit $Arguments 2>$log"
    if ($LASTEXITCODE -ne 0) {
        $out | Write-Host
        Invoke-InService spark-master "tail -40 $log" | Write-Host
        Write-Host "[FAIL] $Name"
        exit 1
    }
    $out
}
