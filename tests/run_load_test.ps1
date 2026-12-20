# Run from PowerShell with Python and Docker Compose available.
$ErrorActionPreference = 'Stop'
Push-Location (Split-Path $PSScriptRoot -Parent)
try {
    python tests/run_load_test.py @args
    if ($LASTEXITCODE -ne 0) { throw "Trial incomplete. Review evidence/load_tests before retrying." }
} finally { Pop-Location }
