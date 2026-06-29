$ErrorActionPreference = "Stop"

$SecretsFile = "C:\secrets\sol_bot.env"
$DataDir = "C:\secrets\sol_bot_data"
$Image = "solana-stealth-bot"

if (-not (Test-Path $SecretsFile)) {
    throw "Missing secrets file: $SecretsFile"
}

New-Item -ItemType Directory -Force -Path $DataDir | Out-Null
Set-Location $PSScriptRoot

Write-Host "Building $Image (growth / volume-leader mode)..."
docker build -t $Image .

Write-Host "Stopping old workers..."
docker rm -f trading-bot jto-trading-bot jup-trading-bot 2>$null | Out-Null

Write-Host "Starting growth trader (Helius flow on port 8787)..."
docker run -d `
    --name trading-bot `
    --env-file $SecretsFile `
    -p 8787:8787 `
    -v "${DataDir}:/app/data" `
    $Image | Out-Null

Write-Host ""
docker ps --filter "name=trading-bot" --format "table {{.Names}}\t{{.Status}}"
Write-Host ""
Write-Host "Monitor: docker logs -f trading-bot"
Write-Host "Position state: $DataDir\position.json"
Write-Host "Helius webhooks: run .\setup-webhook-tunnel.ps1 for push webhook setup"
