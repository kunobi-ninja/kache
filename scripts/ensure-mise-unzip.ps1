$ErrorActionPreference = 'Stop'

$existingUnzip = Get-Command unzip -CommandType Application -ErrorAction SilentlyContinue

# The pinned mise action calls unzip <archive> -d <destination>. Supply that
# operation with the Windows .NET ZIP library on images without unzip.exe.
$bin = Join-Path $env:RUNNER_TEMP 'mise-unzip'
New-Item -ItemType Directory -Path $bin -Force | Out-Null
$unzip = Join-Path $bin 'unzip.cmd'
@'
@echo off
setlocal
if /I not "%~2"=="-d" exit /b 2
set "MISE_ZIP_ARCHIVE=%~1"
set "MISE_ZIP_DEST=%~3"
"%SystemRoot%\System32\WindowsPowerShell\v1.0\powershell.exe" -NoProfile -NonInteractive -Command "$ErrorActionPreference = 'Stop'; Add-Type -AssemblyName System.IO.Compression.FileSystem; [System.IO.Compression.ZipFile]::ExtractToDirectory($env:MISE_ZIP_ARCHIVE, $env:MISE_ZIP_DEST)"
exit /b %ERRORLEVEL%
'@ | Set-Content -LiteralPath $unzip -Encoding Ascii

# Exercise the same command line on images that still have an unzip binary.
$scratch = Join-Path $bin "test files $([guid]::NewGuid())"
New-Item -ItemType Directory -Path $scratch -Force | Out-Null
$sample = Join-Path $scratch 'sample.txt'
$archive = Join-Path $scratch 'sample.zip'
$destination = Join-Path $scratch 'extracted files'
'mise zip check' | Set-Content -LiteralPath $sample -Encoding Ascii
Compress-Archive -LiteralPath $sample -DestinationPath $archive -Force
& $unzip $archive '-d' $destination
if ($LASTEXITCODE -ne 0 -or (Get-Content -LiteralPath (Join-Path $destination 'sample.txt')) -ne 'mise zip check') {
    throw 'The Windows PowerShell ZIP extractor failed its check.'
}
Write-Host 'Verified the Windows PowerShell ZIP extractor for mise.'

if (-not $existingUnzip) {
    Add-Content -LiteralPath $env:GITHUB_PATH -Value $bin -Encoding utf8
}
