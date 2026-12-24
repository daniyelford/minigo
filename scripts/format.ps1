$ErrorActionPreference = "Stop"

$ProjectRoot = Split-Path -Parent $PSScriptRoot

Set-Location $ProjectRoot

Write-Host "Formatting Go files..." -ForegroundColor Cyan

gofmt -w ./cmd ./internal ./pkg

if ($LASTEXITCODE -ne 0) {
    Write-Host "Formatting FAILED" -ForegroundColor Red
    exit $LASTEXITCODE
}

Write-Host "Formatting completed." -ForegroundColor Green
