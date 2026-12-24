$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot
$CoordinatorURL = "http://localhost:19000"
$StorageNodeURL = "http://localhost:19001"
$NodeID = "node-1"
$CoordinatorDataDir = Join-Path $ProjectRoot "data\coordinator"
$ObjectIndexPath = Join-Path $CoordinatorDataDir "objects.json"
$DataDir = Join-Path $ProjectRoot "data\nodes\$NodeID"
Set-Location $ProjectRoot
function Test-Endpoint {
    param([string]$URL)
    try {
        $null = Invoke-RestMethod -Uri $URL -TimeoutSec 2
        return $true
    }
    catch {
        return $false
    }
}
function Wait-Endpoint {
    param(
        [string]$URL,
        [int]$TimeoutSeconds = 30
    )
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        if (Test-Endpoint -URL $URL) {
            return $true
        }
        Start-Sleep -Seconds 1
    }
    return $false
}
Write-Host ""
Write-Host "====================================" -ForegroundColor Cyan
Write-Host "       minigo - Starting" -ForegroundColor Cyan
Write-Host "====================================" -ForegroundColor Cyan
Write-Host ""
# Create required data directories.
New-Item -ItemType Directory -Force -Path $DataDir | Out-Null
New-Item -ItemType Directory -Force -Path $CoordinatorDataDir | Out-Null
# Start Coordinator.
if (Test-Endpoint -URL "$CoordinatorURL/health") {
    Write-Host "[OK] Coordinator is already running." -ForegroundColor Green
}
else {
    Write-Host "[START] Starting Coordinator..." -ForegroundColor Yellow
    $CoordinatorCommand = "Set-Location -LiteralPath '$ProjectRoot'; go run ./cmd/coordinator -listen :19000 -object-index '$ObjectIndexPath'"
    Start-Process `
        -FilePath "powershell.exe" `
        -WindowStyle Hidden `
        -WorkingDirectory $ProjectRoot `
        -ArgumentList @("-NoProfile", "-Command", $CoordinatorCommand)
    if (-not (Wait-Endpoint -URL "$CoordinatorURL/health")) {
        throw "Coordinator did not become ready within 30 seconds."
    }
    Write-Host "[OK] Coordinator is ready." -ForegroundColor Green
}
# Start Storage Node.
if (Test-Endpoint -URL "$StorageNodeURL/health") {
    Write-Host "[OK] Storage Node is already running." -ForegroundColor Green
}
else {
    Write-Host "[START] Starting Storage Node..." -ForegroundColor Yellow
    $NodeCommand = "Set-Location -LiteralPath '$ProjectRoot'; go run ./cmd/storage-node -id $NodeID -listen :19001 -address $StorageNodeURL -data '$DataDir' -coordinator $CoordinatorURL"
    Start-Process `
        -FilePath "powershell.exe" `
        -WindowStyle Hidden `
        -WorkingDirectory $ProjectRoot `
        -ArgumentList @("-NoProfile", "-Command", $NodeCommand)
    if (-not (Wait-Endpoint -URL "$StorageNodeURL/health")) {
        throw "Storage Node did not become ready within 30 seconds."
    }
    Write-Host "[OK] Storage Node is ready." -ForegroundColor Green
}
# Wait until Storage Node registers itself.
Write-Host ""
Write-Host "Waiting for Storage Node registration..." -ForegroundColor Yellow
$registered = $false
$deadline = (Get-Date).AddSeconds(30)
while ((Get-Date) -lt $deadline) {
    try {
        $result = Invoke-RestMethod -Uri "$CoordinatorURL/nodes" -TimeoutSec 3
        $node = $result.nodes |
            Where-Object { $_.id -eq $NodeID -and $_.status -eq "online" }
        if ($node) {
            $registered = $true
            break
        }
    }
    catch {
        # Retry until timeout.
    }
    Start-Sleep -Seconds 1
}
if (-not $registered) {
    throw "Storage Node did not register with Coordinator."
}

# Start Web API.
# Start Web API.
$WebAPIURL = "http://localhost:18080"

if (Test-Endpoint -URL "$WebAPIURL/health") {
    Write-Host "[OK] Web API is already running." -ForegroundColor Green
}
else {
    Write-Host "[START] Starting Web API..." -ForegroundColor Yellow

    $WebAPICommand = "Set-Location -LiteralPath '$ProjectRoot'; go run ./cmd/web-api -listen :18080 -coordinator $CoordinatorURL"

    Start-Process `
        -FilePath "powershell.exe" `
        -WindowStyle Hidden `
        -WorkingDirectory $ProjectRoot `
        -ArgumentList @("-NoProfile", "-Command", $WebAPICommand)

    if (-not (Wait-Endpoint -URL "$WebAPIURL/health")) {
        throw "Web API did not become ready within 30 seconds."
    }

    Write-Host "[OK] Web API is ready." -ForegroundColor Green
}

Write-Host ""
Write-Host "====================================" -ForegroundColor Green
Write-Host "       minigo is READY" -ForegroundColor Green
Write-Host "====================================" -ForegroundColor Green
Write-Host ""
Write-Host "Coordinator : $CoordinatorURL"
Write-Host "Storage Node: $StorageNodeURL"
Write-Host "Node ID     : $NodeID"
Write-Host "Data Dir    : $DataDir"
Write-Host "Web API      : $WebAPIURL"
Write-Host ""
Write-Host "Registered Nodes:" -ForegroundColor Cyan
$result = Invoke-RestMethod `
    -Uri "$CoordinatorURL/nodes" `
    -TimeoutSec 5

$result.nodes |
    Format-Table id, address, status, free_bytes, reserved_bytes, committed_bytes -AutoSize
Write-Host ""
Write-Host "Upload endpoint:"
Write-Host "PUT $WebAPIURL/objects/{object-key}" -ForegroundColor Yellow
Write-Host ""

