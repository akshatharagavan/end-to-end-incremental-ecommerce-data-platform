param(
    [Parameter(Mandatory = $true)]
    [ValidateSet("extract", "merge", "quality", "warehouse", "dbt")]
    [string]$TaskName,

    [string]$SnapshotFile
)

$ErrorActionPreference = "Stop"

$ProjectRoot = "D:\DataEngineering\Project1_Batch_ELT"
$PythonExe = Join-Path $ProjectRoot ".venv\Scripts\python.exe"

Set-Location $ProjectRoot

if (-not (Test-Path $PythonExe)) {
    throw "Python executable not found: $PythonExe"
}

function Invoke-ProjectPython {
    param(
        [Parameter(Mandatory = $true)]
        [string[]]$Arguments
    )

    & $PythonExe @Arguments

    if ($LASTEXITCODE -ne 0) {
        $code = $LASTEXITCODE
        throw "Python process failed with exit code $code"
    }
}

switch ($TaskName) {

    "extract" {
        Write-Host "Starting incremental extraction..."

        Invoke-ProjectPython @(
            "-m",
            "src.ingestion.incremental_extract"
        )
    }

    "merge" {
        if ([string]::IsNullOrWhiteSpace($SnapshotFile)) {
            throw "SnapshotFile is required for the merge task."
        }

        Write-Host "Starting Silver incremental merge..."

        Invoke-ProjectPython @(
            "-m",
            "src.transformations.apply_incremental_orders",
            "--file",
            $SnapshotFile
        )
    }

    "quality" {
        Write-Host "Starting data quality validation..."

        Invoke-ProjectPython @(
            "-m",
            "scripts.run_phase7_quality"
        )
    }

    "warehouse" {
        Write-Host "Starting MySQL warehouse rebuild..."

        Invoke-ProjectPython @(
            "-m",
            "src.warehouse.build_warehouse"
        )
    }

    "dbt" {
        Write-Host "Starting dbt build..."

        Invoke-ProjectPython @(
            "scripts\run_dbt_for_airflow.py"
        )
    }
}

Write-Host "Task completed successfully: $TaskName"
exit 0
