$ErrorActionPreference = "Stop"
$apiUrl = if ($env:API_URL) { $env:API_URL } else { "http://localhost:3000" }

$body = @{
    customerId = "C001"
    items = @(
        @{ productId = "P001"; quantity = 2; unitPrice = 150000 }
        @{ productId = "P002"; quantity = 1; unitPrice = 50000 }
    )
} | ConvertTo-Json -Depth 4

Write-Host "1. Sending a sample order to $apiUrl/orders"
$stopwatch = [System.Diagnostics.Stopwatch]::StartNew()
$response = Invoke-RestMethod -Uri "$apiUrl/orders" -Method Post -ContentType "application/json" -Body $body
$stopwatch.Stop()

$response | ConvertTo-Json -Depth 6
Write-Host "Client received the response after $($stopwatch.ElapsedMilliseconds) ms."

Write-Host "2. Waiting 8 seconds so all three independent workers can show their outcomes"
Start-Sleep -Seconds 8

Write-Host "3. Matching log entries"
docker compose logs --no-color order-service inventory-worker notification-worker analytics-worker
