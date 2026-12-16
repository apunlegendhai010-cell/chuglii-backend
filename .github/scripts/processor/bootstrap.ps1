$ErrorActionPreference = 'Stop'
$sha = if ($env:GITHUB_SHA) { $env:GITHUB_SHA.Substring(0, 7) } else { 'unknown' }
Write-Host ""
Write-Host "  ==============================================================" -ForegroundColor DarkCyan
Write-Host "   PROCESSOR NODE  -  GitHub Actions session" -ForegroundColor Cyan
Write-Host "  ==============================================================" -ForegroundColor DarkCyan
Write-Host "   run       #$env:GITHUB_RUN_NUMBER"
Write-Host "   trigger   $env:PROCESSOR_TRIGGER"
Write-Host "   commit    $sha"
Write-Host "   runner    $env:RUNNER_NAME"
Write-Host ""
Get-Process chaturbate-dvr -ErrorAction SilentlyContinue | Stop-Process -Force -ErrorAction SilentlyContinue
echo "START_TIME=$([DateTimeOffset]::UtcNow.ToUnixTimeSeconds())" >> $env:GITHUB_ENV
echo "START_UTC=$([DateTime]::UtcNow.ToString('yyyy-MM-dd HH:mm:ss'))" >> $env:GITHUB_ENV
echo "PROCESSOR_EXIT_CODE=" >> $env:GITHUB_ENV
