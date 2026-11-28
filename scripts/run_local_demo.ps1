$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
$Py = "C:\Users\yy003\AppData\Local\Programs\Python\Python313\python.exe"
if (-not (Test-Path $Py)) { $Py = "python" }

Write-Host "Starting VoltGuard local pipeline (Simulator, Transforms, Bridge, Vite)..." -ForegroundColor Cyan

$jobs = @(
    Start-Process -FilePath $Py -ArgumentList "simulator/app.py" -WorkingDirectory $Root -PassThru
    Start-Process -FilePath $Py -ArgumentList "transforms/battery_guardrails/main.py" -WorkingDirectory $Root -PassThru
    Start-Process -FilePath $Py -ArgumentList "transforms/charger_router/main.py" -WorkingDirectory $Root -PassThru
    Start-Process -FilePath $Py -ArgumentList "bridge/app.py" -WorkingDirectory $Root -PassThru
    Start-Process -FilePath "npm.cmd" -ArgumentList "run","dev" -WorkingDirectory (Join-Path $Root "frontend") -PassThru
)

Write-Host "VoltGuard running! Open http://localhost:5173 (Press Ctrl+C or close child windows to stop)" -ForegroundColor Green
try {
    Wait-Process -Id ($jobs | ForEach-Object { $_.Id })
} finally {
    foreach ($p in $jobs) {
        if (-not $p.HasExited) { Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue }
    }
}
