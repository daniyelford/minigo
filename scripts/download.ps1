
param(
    [Parameter(Mandatory = $true)]
    [string]$Key,

    [string]$Output
)

$ErrorActionPreference = "Stop"

$ProjectRoot = Split-Path -Parent $PSScriptRoot
$CoordinatorURL = "http://localhost:19000"
$DownloadsDir = Join-Path $ProjectRoot "data\downloads"

Write-Host ""
Write-Host "====================================" -ForegroundColor Cyan
Write-Host "      minigo - Download" -ForegroundColor Cyan
Write-Host "====================================" -ForegroundColor Cyan

if ([string]::IsNullOrWhiteSpace($Key)) {
    throw "Object key cannot be empty."
}

if (-not (Get-Command curl.exe -ErrorAction SilentlyContinue)) {
    throw "curl.exe was not found."
}

# Check Coordinator.
try {
    $null = Invoke-RestMethod `
        -Uri "$CoordinatorURL/health" `
        -TimeoutSec 3
}
catch {
    throw "Coordinator is not running. Start it with .\scripts\run.ps1"
}

# Resolve output path.
if ([string]::IsNullOrWhiteSpace($Output)) {
    $extension = [System.IO.Path]::GetExtension($Key)
    $randomName = [Guid]::NewGuid().ToString("N") + $extension

    $OutputPath = Join-Path $DownloadsDir $randomName
}
else {
    $OutputPath = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($Output)
}

$OutputDirectory = Split-Path -Parent $OutputPath

if ($OutputDirectory -and -not (Test-Path -LiteralPath $OutputDirectory)) {
    New-Item -ItemType Directory -Path $OutputDirectory -Force | Out-Null
}

if (Test-Path -LiteralPath $OutputPath) {
    throw "Output file already exists: $OutputPath"
}

$EscapedKey = [Uri]::EscapeDataString($Key)
$DownloadURL = "$CoordinatorURL/objects/$EscapedKey"

Write-Host ""
Write-Host "Object Key : $Key"
Write-Host "Target     : $DownloadURL"
Write-Host "Output     : $OutputPath"
Write-Host ""

Write-Host "Downloading..." -ForegroundColor Yellow

$output = & curl.exe `
    --path-as-is `
    --silent `
    --show-error `
    --fail `
    --output "$OutputPath" `
    --write-out "HTTP_STATUS:%{http_code}" `
    $DownloadURL 2>&1 | Out-String

$curlExitCode = $LASTEXITCODE

Write-Host ""
Write-Host $output

if ($curlExitCode -ne 0 -or $output -notmatch 'HTTP_STATUS:200') {
    if (Test-Path -LiteralPath $OutputPath) {
        Remove-Item -LiteralPath $OutputPath -Force
    }

    throw "Download failed. curl exit code: $curlExitCode"
}

$DownloadedFile = Get-Item -LiteralPath $OutputPath

Write-Host ""
Write-Host "Downloaded successfully." -ForegroundColor Green
Write-Host "File size : $($DownloadedFile.Length) bytes"
Write-Host "Saved to  : $OutputPath"
Write-Host ""
