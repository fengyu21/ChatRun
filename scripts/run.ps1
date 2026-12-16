param(
    [int]$Port = 8000,
    [switch]$Reload
)

$projectRoot = Split-Path -Parent $PSScriptRoot
$pythonPath = Join-Path $projectRoot '.venv\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $pythonPath)) {
    throw "Missing virtual environment at $pythonPath. Create it in the project directory first."
}

$backendDir = Join-Path $projectRoot 'backend'
$args = @('-m', 'uvicorn', 'app.main:local_app', '--app-dir', $backendDir,
    '--host', '127.0.0.1', '--port', "$Port", '--no-proxy-headers')
if ($Reload) { $args += '--reload' }
Push-Location $projectRoot
$previousOrigins = $env:P41_PUBLIC_ORIGINS
try {
    if (-not $previousOrigins -and $Port -ne 8000) {
        $env:P41_PUBLIC_ORIGINS = "http://127.0.0.1:$Port,http://localhost:$Port"
    }
    & $pythonPath @args
    $apiExit = $LASTEXITCODE
} finally {
    $env:P41_PUBLIC_ORIGINS = $previousOrigins
    Pop-Location
}
if ($apiExit -ne 0) { exit $apiExit }
