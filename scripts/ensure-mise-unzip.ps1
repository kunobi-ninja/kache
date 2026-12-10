$ErrorActionPreference = 'Stop'

if (Get-Command unzip -CommandType Application -ErrorAction SilentlyContinue) {
    return
}

# The pinned mise action calls unzip <archive> -d <destination>. Supply that
# operation with the Windows archive module on images without unzip.exe.
$bin = Join-Path $env:RUNNER_TEMP 'mise-unzip'
New-Item -ItemType Directory -Path $bin -Force | Out-Null
$unzip = Join-Path $bin 'unzip.cmd'
@'
@echo off
setlocal
if /I not "%~2"=="-d" exit /b 2
set "MISE_ZIP_ARCHIVE=%~1"
set "MISE_ZIP_DEST=%~3"
"%SystemRoot%\System32\WindowsPowerShell\v1.0\powershell.exe" -NoProfile -NonInteractive -ExecutionPolicy Bypass -Command "$ErrorActionPreference = 'Stop'; Expand-Archive -LiteralPath $env:MISE_ZIP_ARCHIVE -DestinationPath $env:MISE_ZIP_DEST -Force"
exit /b %ERRORLEVEL%
'@ | Set-Content -LiteralPath $unzip -Encoding Ascii

Add-Content -LiteralPath $env:GITHUB_PATH -Value $bin -Encoding utf8
Write-Host 'Using the Windows PowerShell ZIP extractor for mise.'
