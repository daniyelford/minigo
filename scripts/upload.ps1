
param(
    [Parameter(Mandatory = $true)]
    [string]$File,

    [Parameter(Mandatory = $true)]
    [string]$Key,

    [Parameter(Mandatory = $false)]
    [string]$ContentType = "application/octet-stream"
)

$ErrorActionPreference = "Stop"

$CoordinatorURL = "http://localhost:19000"

Write-Host ""
Write-Host "====================================" -ForegroundColor Cyan
Write-Host "       minigo - Upload" -ForegroundColor Cyan
Write-Host "====================================" -ForegroundColor Cyan

if (-not (Test-Path -LiteralPath $File -PathType Leaf)) {
    throw "File not found: $File"
}

if ([string]::IsNullOrWhiteSpace($Key)) {
    throw "Object key cannot be empty."
}

if ([string]::IsNullOrWhiteSpace($ContentType)) {
    $ContentType = "application/octet-stream"
}

if (-not (Get-Command curl.exe -ErrorAction SilentlyContinue)) {
    throw "curl.exe was not found."
}

try {
    $null = Invoke-RestMethod `
        -Uri "$CoordinatorURL/health" `
        -TimeoutSec 3
}
catch {
    throw "Coordinator is not running. Start it with .\scripts\run.ps1"
}

$ResolvedFile = (Resolve-Path -LiteralPath $File).Path
$EscapedKey = [Uri]::EscapeDataString($Key)
$UploadURL = "$CoordinatorURL/objects/$EscapedKey"

$FileInfo = Get-Item -LiteralPath $ResolvedFile
$Filename = $FileInfo.Name

Write-Host ""
Write-Host "File        : $ResolvedFile"
Write-Host "Filename    : $Filename"
Write-Host "Size        : $($FileInfo.Length) bytes"
Write-Host "ContentType : $ContentType"
Write-Host "Key         : $Key"
Write-Host "Target      : $UploadURL"
Write-Host ""

Write-Host "Uploading..." -ForegroundColor Yellow

$output = & curl.exe `
    --path-as-is `
    --silent `
    --show-error `
    --write-out "`nHTTP_STATUS:%{http_code}`n" `
    --request PUT `
    --header "X-Object-Filename: $Filename" `
    --header "Content-Type: $ContentType" `
    --data-binary "@$ResolvedFile" `
    $UploadURL 2>&1 | Out-String

$curlExitCode = $LASTEXITCODE

Write-Host ""
Write-Host $output

if ($curlExitCode -ne 0) {
    throw "Upload transport failed. curl exit code: $curlExitCode"
}

if ($output -notmatch 'HTTP_STATUS:201') {
    throw "Upload failed. Expected HTTP 201 Created."
}

Write-Host "Upload completed successfully." -ForegroundColor Green
Write-Host ""
