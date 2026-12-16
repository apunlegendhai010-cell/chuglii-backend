$ErrorActionPreference = 'Stop'
New-Item -ItemType Directory -Force -Path D:/videos | Out-Null
$t0 = Get-Date
$out = & go build -o chaturbate-dvr.exe . 2>&1
if ($LASTEXITCODE -ne 0) {
  $out | Write-Host
  throw "go build failed with exit code $LASTEXITCODE"
}
if (-not (Test-Path chaturbate-dvr.exe)) { throw "build produced no binary" }
$mb = [math]::Round((Get-Item chaturbate-dvr.exe).Length / 1MB, 1)
$sec = [math]::Round(((Get-Date) - $t0).TotalSeconds, 1)
Write-Host "  OK  built chaturbate-dvr.exe  ($mb MB in ${sec}s)" -ForegroundColor Green
