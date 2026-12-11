<#
.SYNOPSIS
  Runs the lakehouse jobs on the course Spark cluster.

.EXAMPLE
  .\run.ps1                 # all jobs, in order
  .\run.ps1 -Jobs 02,03     # selected jobs
  .\run.ps1 -LoadData -Csv D:\data\food_inspections.csv   # put the CSV in HDFS first
#>
param(
    [string[]]$Jobs = @("01", "02", "03", "04", "05", "06"),
    [switch]$LoadData,
    [string]$Csv = "",
    [string]$HadoopDir = "$PSScriptRoot\..\lab 1\docker-hadoop",
    [string]$DeltaPackage = "io.delta:delta-spark_2.12:3.2.1"
)
$ErrorActionPreference = "Stop"
$repo = $PSScriptRoot

if ($LoadData) {
    if (-not (Test-Path $Csv)) { throw "CSV not found: $Csv" }
    Push-Location $HadoopDir
    docker compose cp $Csv namenode:/tmp/food_inspections.csv
    docker compose exec namenode hdfs dfs -mkdir -p /food/raw
    docker compose exec namenode hdfs dfs -put -f /tmp/food_inspections.csv /food/raw/
    docker compose exec namenode rm /tmp/food_inspections.csv
    docker compose exec namenode hdfs dfs -ls -h /food/raw
    Pop-Location
}

# Ship the job code to the driver (spark-master container)
docker exec spark-master mkdir -p /opt/work/results | Out-Null
docker cp "$repo\jobs" spark-master:/opt/work/ | Out-Null

$scripts = @{
    "01" = "01_csv_to_parquet.py"; "02" = "02_lakehouse.py"; "03" = "03_delta_operations.py"
    "04" = "04_analysis.py";       "05" = "05_incremental.py"; "06" = "06_optimization.py"
}
New-Item -ItemType Directory -Force "$repo\results\logs" | Out-Null

foreach ($j in $Jobs) {
    $j = "{0:D2}" -f [int]"$j"   # "-Jobs 01,02" arrives as integers 1,2
    $script = $scripts[$j]
    if (-not $script) { throw "unknown job '$j'" }
    Write-Host "=== job $j : $script ===" -ForegroundColor Cyan
    $log = "$repo\results\logs\$($script -replace '\.py$', '.log')"
    $sw = [Diagnostics.Stopwatch]::StartNew()
    docker exec -w /opt/work/jobs -e RESULTS_DIR=/opt/work/results spark-master `
        /opt/spark/bin/spark-submit `
        --master spark://spark-master:7077 `
        --packages $DeltaPackage `
        --conf spark.driver.memory=1g `
        --conf spark.executor.memory=1g `
        --conf spark.jars.ivy=/opt/work/.ivy2 `
        --py-files /opt/work/jobs/common.py,/opt/work/jobs/transforms.py `
        /opt/work/jobs/$script 2>&1 | Tee-Object -FilePath $log
    $code = $LASTEXITCODE
    Write-Host ("job {0} finished in {1:n0}s (exit {2})" -f $j, $sw.Elapsed.TotalSeconds, $code)
    docker cp spark-master:/opt/work/results/. "$repo\results\" | Out-Null
    if ($code -ne 0) { throw "job $j failed, see $log" }
}
