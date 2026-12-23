<#
.SYNOPSIS
    Send a signed test webhook to the local API.
.EXAMPLE
    .\scripts\send_webhook.ps1                     # valid signature   -> 202
    .\scripts\send_webhook.ps1 -BadSignature       # wrong secret      -> 401
    .\scripts\send_webhook.ps1 -EventId evt_dup_1  # choose the event id
    .\scripts\send_webhook.ps1 -OrderRef ord_7     # choose the order
#>
param(
    [string]$Url = "http://127.0.0.1:$(if ($env:API_PORT) { $env:API_PORT } else { '8000' })/webhooks/payments",
    [string]$EventId = "evt_$([guid]::NewGuid().ToString('N').Substring(0, 12))",
    [string]$OrderRef = 'ord_42',
    [switch]$BadSignature
)

$ErrorActionPreference = 'Stop'

# Read WEBHOOK_SECRET from .env (same value the API uses).
$envFile = Join-Path $PSScriptRoot '..\.env'
$line = Get-Content $envFile | Where-Object { $_ -match '^\s*WEBHOOK_SECRET\s*=' } | Select-Object -First 1
if (-not $line) { throw "WEBHOOK_SECRET not found in $envFile" }
$secret = ($line -split '=', 2)[1].Trim()
if ($BadSignature) { $secret = 'definitely-not-the-real-secret' }

$payload = [ordered]@{
    event_id   = $EventId
    type       = 'payment.succeeded'
    amount     = 1999
    currency   = 'USD'
    order_ref  = $OrderRef
    created_at = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ')
} | ConvertTo-Json -Compress

# Sign the exact bytes we will send.
$bodyBytes = [System.Text.Encoding]::UTF8.GetBytes($payload)
$hmac = New-Object System.Security.Cryptography.HMACSHA256 (, [System.Text.Encoding]::UTF8.GetBytes($secret))
$hex = -join ($hmac.ComputeHash($bodyBytes) | ForEach-Object { $_.ToString('x2') })
$signature = "sha256=$hex"

Write-Host "POST $Url"
Write-Host "Body:      $payload"
Write-Host "Signature: $signature"

try {
    $resp = Invoke-WebRequest -Uri $Url -Method Post -Body $bodyBytes -UseBasicParsing `
        -ContentType 'application/json' -Headers @{ 'X-Signature' = $signature }
    Write-Host "-> $($resp.StatusCode) $($resp.Content)" -ForegroundColor Green
}
catch [System.Net.WebException] {
    $r = $_.Exception.Response
    if ($null -eq $r) { throw }
    $text = (New-Object System.IO.StreamReader($r.GetResponseStream())).ReadToEnd()
    Write-Host "-> $([int]$r.StatusCode) $text" -ForegroundColor Yellow
}
