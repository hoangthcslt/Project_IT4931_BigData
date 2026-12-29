# Shared helpers for the project PowerShell scripts (Windows PowerShell 5.1, ASCII only).

$script:RepoRoot = Split-Path -Parent $PSScriptRoot
$script:Services = @('zookeeper', 'kafka', 'namenode', 'datanode', 'spark-master', 'spark-worker', 'elasticsearch', 'kibana')

function Get-FreeRamGB {
    [math]::Round((Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory / 1MB, 2)
}

function Invoke-InService {
    # Runs a bash command inside a compose service. Avoid double quotes in $Command.
    param([string]$Service, [string]$Command)
    docker compose exec -T $Service bash -c $Command
}

function Wait-Until {
    param([string]$Name, [scriptblock]$Test, [int]$TimeoutSec = 180)
    $sw = [Diagnostics.Stopwatch]::StartNew()
    while ($sw.Elapsed.TotalSeconds -lt $TimeoutSec) {
        $ok = $false
        try { $ok = [bool](& $Test) } catch { $ok = $false }
        if ($ok) {
            Write-Host ("  [OK]   {0} ({1:N0}s)" -f $Name, $sw.Elapsed.TotalSeconds)
            return $true
        }
        Start-Sleep -Seconds 3
    }
    Write-Host ("  [FAIL] {0} not ready after {1}s" -f $Name, $TimeoutSec)
    return $false
}

function Get-OomKilledContainers {
    $names = docker compose ps -a -q
    foreach ($id in $names) {
        $line = docker inspect --format '{{.Name}} {{.State.OOMKilled}} {{.State.Status}}' $id
        if ($line -match ' true ') { $line }
    }
}

function Start-MemorySampler {
    # Appends "time,container,MiB" rows until the job is stopped.
    param([string]$CsvPath)
    # The job starts in another directory, so it needs an absolute path.
    $CsvPath = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($CsvPath)
    if (-not (Test-Path $CsvPath)) { 'time,container,mib' | Out-File -FilePath $CsvPath -Encoding ascii }
    Start-Job -ArgumentList $CsvPath -ScriptBlock {
        param($csv)
        while ($true) {
            $rows = docker stats --no-stream --format '{{.Name}};{{.MemUsage}}'
            $now = Get-Date -Format 'HH:mm:ss'
            foreach ($r in $rows) {
                if ($r -match '^(mta-[^;]+);([\d.]+)(GiB|MiB|KiB)') {
                    $v = [double]::Parse($Matches[2], [Globalization.CultureInfo]::InvariantCulture)
                    if ($Matches[3] -eq 'GiB') { $v = $v * 1024 }
                    if ($Matches[3] -eq 'KiB') { $v = $v / 1024 }
                    "$now,$($Matches[1]),$([math]::Round($v))" | Out-File -FilePath $csv -Append -Encoding ascii
                }
            }
            Start-Sleep -Seconds 2
        }
    }
}

function Show-PeakMemory {
    param([string]$CsvPath)
    Write-Host "Peak memory per container (sampled every few seconds, from docker stats):"
    Import-Csv $CsvPath | Group-Object container | Sort-Object Name | ForEach-Object {
        $peak = ($_.Group | ForEach-Object { [int]$_.mib } | Measure-Object -Maximum).Maximum
        Write-Host ("  {0,-20} {1,6} MiB  ({2} samples)" -f $_.Name, $peak, $_.Count)
    }
}

function Save-Utf8 {
    # Writes the piped lines as UTF-8 without BOM and passes them on (Tee-Object writes UTF-16).
    param([string]$Path)
    $lines = @($input | ForEach-Object { "$_" })
    $full = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($Path)
    [IO.File]::WriteAllLines($full, [string[]]$lines)
    $lines
}
