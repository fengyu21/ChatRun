$projectRoot = Split-Path -Parent $PSScriptRoot
$pythonPath = Join-Path $projectRoot '.venv\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $pythonPath)) {
    throw "Missing virtual environment at $pythonPath. Create it in the project directory first."
}

Push-Location $projectRoot
try {
    $testTemp = Join-Path $projectRoot ('.tmp\pytest-' + [Guid]::NewGuid().ToString('N'))
    & $pythonPath -m pytest -q -p no:cacheprovider --basetemp=$testTemp
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    & (Join-Path $projectRoot '.venv\Scripts\ruff.exe') check backend\app backend\tests
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    & (Join-Path $projectRoot '.venv\Scripts\ruff.exe') format --check backend\app backend\tests
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
} finally {
    Pop-Location
}
