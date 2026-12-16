$ErrorActionPreference = 'Stop'
if ([string]::IsNullOrWhiteSpace($env:MINI_ENV)) { Write-Warning "MINI_ENV secret is empty" }
$text = ($env:MINI_ENV -replace "`r`n", "`n")
[System.IO.File]::WriteAllText("$PWD/.env", $text, (New-Object System.Text.UTF8Encoding($false)))
Write-Host "  .env written ($($text.Length) chars)" -ForegroundColor DarkGray
