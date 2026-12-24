$ErrorActionPreference = "Stop"

$ProjectRoot = Split-Path -Parent $PSScriptRoot

Set-Location $ProjectRoot

Write-Host ""
Write-Host "==================================" -ForegroundColor Cyan
Write-Host " minigo - Running Tests"
Write-Host "==================================" -ForegroundColor Cyan
Write-Host ""

go test -count=1 ./...

if ($LASTEXITCODE -ne 0) {
    Write-Host "Tests FAILED" -ForegroundColor Red
    exit $LASTEXITCODE
}

Write-Host ""
Write-Host "Standard tests PASSED" -ForegroundColor Green

Write-Host ""
Write-Host "Running Race Tests..." -ForegroundColor Cyan

go test -race -count=1 ./...

if ($LASTEXITCODE -ne 0) {
    Write-Host "Race Tests FAILED" -ForegroundColor Red
    exit $LASTEXITCODE
}

Write-Host ""
Write-Host "All tests PASSED (Standard + Race)" -ForegroundColor Green