$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
$dir = 'C:/ffmpeg-bin'
$ok = (Test-Path "$dir/ffmpeg.exe") -and (Test-Path "$dir/ffprobe.exe")
if ($ok) {
  try {
    & "$dir/ffmpeg.exe" -version *> $null
    if ($LASTEXITCODE -ne 0) { $ok = $false }
  } catch { $ok = $false }
}
if (-not $ok) {
  Write-Host "  Cache miss - installing FFmpeg via Chocolatey ..." -ForegroundColor Yellow
  Remove-Item $dir -Recurse -Force -ErrorAction SilentlyContinue
  New-Item -ItemType Directory -Force -Path $dir | Out-Null
  $tools = 'C:/ProgramData/chocolatey/lib/ffmpeg/tools'
  $existing = Get-ChildItem $tools -Recurse -Filter ffmpeg.exe -ErrorAction SilentlyContinue | Select-Object -First 1
  if (-not $existing) {
    $log = "$env:RUNNER_TEMP/choco-ffmpeg.log"
    & choco install ffmpeg -y --no-progress *> $log
    if ($LASTEXITCODE -ne 0) { Get-Content $log; throw "choco install ffmpeg failed" }
  }
  $ff = Get-ChildItem $tools -Recurse -Filter ffmpeg.exe | Select-Object -First 1
  $fp = Get-ChildItem $tools -Recurse -Filter ffprobe.exe | Select-Object -First 1
  if (-not $ff -or -not $fp) { throw "ffmpeg/ffprobe binaries not found after install" }
  Copy-Item $ff.FullName "$dir/ffmpeg.exe" -Force
  Copy-Item $fp.FullName "$dir/ffprobe.exe" -Force
}
echo $dir >> $env:GITHUB_PATH
$v = (& "$dir/ffmpeg.exe" -version | Select-Object -First 1)
Write-Host "  $v" -ForegroundColor DarkGray
