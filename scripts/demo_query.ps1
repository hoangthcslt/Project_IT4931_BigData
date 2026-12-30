# Live demo: print one query, its result and the run time. Usage: scripts\demo_query.ps1 2
[CmdletBinding()]
param([ValidateRange(1, 5)][int]$Query = 2)

$ErrorActionPreference = 'Continue'
$sw = [Diagnostics.Stopwatch]::StartNew()
. (Join-Path $PSScriptRoot 'query_common.ps1')
Set-Location $script:RepoRoot

Confirm-QueryServices
Invoke-SparkScript "demo_q$Query" "src/query/run_query.py $Query --show-sql" | Write-Host
Write-Host ("Total time: {0:N0} s" -f $sw.Elapsed.TotalSeconds)
exit 0
