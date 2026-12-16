$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
$goRoot = 'C:/go-toolchain'
if (Test-Path "$goRoot/bin/go.exe") {
  Write-Host "  Go toolchain already present" -ForegroundColor DarkGray
} else {
  $t0 = Get-Date
  Write-Host "  Downloading Go 1.26.0 ..." -ForegroundColor DarkGray
  $zip = "$env:RUNNER_TEMP/go.zip"
  Invoke-WebRequest -Uri 'https://go.dev/dl/go1.26.0.windows-amd64.zip' -OutFile $zip -UseBasicParsing
  $extract = 'C:/go-extract'
  Remove-Item $extract -Recurse -Force -ErrorAction SilentlyContinue
  New-Item -ItemType Directory -Force -Path $extract | Out-Null
  & tar.exe -xf $zip -C $extract
  if ($LASTEXITCODE -ne 0) { Expand-Archive -Path $zip -DestinationPath $extract -Force }
  Move-Item "$extract/go" $goRoot -Force
  Remove-Item $zip -Force -ErrorAction SilentlyContinue
  Remove-Item $extract -Recurse -Force -ErrorAction SilentlyContinue
  Write-Host ("  Go installed in {0:N1}s" -f ((Get-Date) - $t0).TotalSeconds) -ForegroundColor DarkGray
}
echo "$goRoot/bin" >> $env:GITHUB_PATH
& "$goRoot/bin/go.exe" version
