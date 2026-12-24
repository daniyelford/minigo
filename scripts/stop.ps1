
$ErrorActionPreference = "Stop"

$Ports = @(19000, 19001, 18080)

Write-Host ""
Write-Host "====================================" -ForegroundColor Cyan
Write-Host "       minigo - Stopping" -ForegroundColor Cyan
Write-Host "====================================" -ForegroundColor Cyan

foreach ($Port in $Ports) {
    $connections = Get-NetTCPConnection `
        -LocalPort $Port `
        -State Listen `
        -ErrorAction SilentlyContinue

    if (-not $connections) {
        Write-Host "[SKIP] Port $Port is already stopped." -ForegroundColor DarkGray
        continue
    }

    foreach ($connection in $connections) {
        $processId = $connection.OwningProcess

        if ($processId -eq 0) {
            continue
        }

        $process = Get-CimInstance Win32_Process `
            -Filter "ProcessId = $processId"

        if (-not $process) {
            continue
        }

        $commandLine = $process.CommandLine

        if ($commandLine -notmatch 'minigo|cmd[/\\]coordinator|cmd[/\\]storage-node|cmd[/\\]web-api|coordinator\.exe|storage-node\.exe|web-api\.exe') {
            Write-Host "[SKIP] Port $Port belongs to another application (PID $processId)." -ForegroundColor Yellow
            continue
        }

        Stop-Process -Id $processId -Force

        Write-Host "[STOPPED] Port $Port - PID $processId" -ForegroundColor Green
    }
}

Write-Host ""
Write-Host "minigo shutdown completed." -ForegroundColor Green
Write-Host ""
