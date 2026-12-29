# Runs the five Spark SQL queries, the partition pruning EXPLAIN, the independent check
# and the SQL fixture tests. Windows PowerShell 5.1, ASCII only.
[CmdletBinding()]
param(
    [string]$ResultsDir = 'docs\storage\query_results',
    # Do not point this at docs\storage\evidence unless you want to overwrite saved evidence.
    [string]$EvidenceDir = (Join-Path $env:TEMP 'mta-task3')
)

$ErrorActionPreference = 'Continue'
. (Join-Path $PSScriptRoot 'query_common.ps1')
Set-Location $script:RepoRoot
New-Item -ItemType Directory -Force $ResultsDir, $EvidenceDir | Out-Null

Confirm-QueryServices

Write-Host '== queries'
Invoke-SparkScript 'queries' 'src/query/run_query.py all --csv-dir /tmp/work/task3/results' |
    Save-Utf8 (Join-Path $EvidenceDir 'queries_output.txt') | Write-Host
docker compose cp spark-master:/tmp/work/task3/results/. $ResultsDir 2>$null
if ($LASTEXITCODE -ne 0) { Write-Host '[FAIL] could not copy the CSV results'; exit 1 }

Write-Host '== partition pruning'
Invoke-SparkScript 'explain' 'src/query/explain_pruning.py' |
    Save-Utf8 (Join-Path $EvidenceDir 'explain_pruning.txt') | Write-Host

Write-Host '== SQL fixture tests'
$out = Invoke-InService spark-master 'cd /opt/project && python3 -m pytest -q tests/storage -p no:cacheprovider 2>&1'
$code = $LASTEXITCODE
$out | Save-Utf8 (Join-Path $EvidenceDir 'pytest_in_container.txt') | Write-Host
if ($code -ne 0) { Write-Host '[FAIL] tests'; exit 1 }

if ($ResultsDir -eq 'docs\storage\query_results') {
    Write-Host '== independent check of Q1 and Q2 from the raw TXT files (host, a few minutes)'
    $out = python src\query\verify_queries.py
    $code = $LASTEXITCODE
    $out | Save-Utf8 (Join-Path $EvidenceDir 'verify_queries.json') | Write-Host
    if ($code -ne 0) { Write-Host '[FAIL] independent check'; exit 1 }
}

Write-Host '[OK] queries, pruning check, tests and verification passed'
exit 0
