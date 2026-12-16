$projectRoot = Split-Path -Parent $PSScriptRoot
$pythonPath = Join-Path $projectRoot '.venv\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $pythonPath)) {
    throw "Missing virtual environment at $pythonPath. Create it in the project directory first."
}

Push-Location $projectRoot
$previousPath = $env:PYTHONPATH
try {
    $env:PYTHONPATH = Join-Path $projectRoot 'backend'
    & $pythonPath -m app.worker
    $workerExit = $LASTEXITCODE
} finally {
    $env:PYTHONPATH = $previousPath
    Pop-Location
}
if ($workerExit -ne 0) { exit $workerExit }
