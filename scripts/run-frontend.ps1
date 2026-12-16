param(
    [int]$Port = 8000
)

& (Join-Path $PSScriptRoot 'run.ps1') -Port $Port
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
