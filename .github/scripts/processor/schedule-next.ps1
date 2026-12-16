$ErrorActionPreference = 'Continue'
& gh workflow run processor.yml --repo "$env:GITHUB_REPOSITORY" --ref main -f triggered_by=self-chain *> $null
if ($LASTEXITCODE -ne 0) {
  Write-Host "  WARN: self-chain dispatch failed (node-watchman will re-dispatch)" -ForegroundColor Yellow
} else {
  Write-Host "  Next session queued" -ForegroundColor DarkGray
}
