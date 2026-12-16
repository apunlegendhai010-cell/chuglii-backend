& .\chaturbate-dvr.exe --processor-mode --no-tunnel
$code = $LASTEXITCODE
echo "PROCESSOR_EXIT_CODE=$code" >> $env:GITHUB_ENV
Write-Host ""
$col = if ($code -eq 0) { 'Green' } else { 'Yellow' }
Write-Host "  Processor exited with code $code" -ForegroundColor $col
exit 0
