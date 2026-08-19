#!/usr/bin/env sh

set -eu

API_URL="${API_URL:-http://localhost:3000}"

echo "1. Sending a sample order to ${API_URL}/orders"
curl -sS -w '\nHTTP %{http_code} - client time: %{time_total}s\n' \
  -X POST "${API_URL}/orders" \
  -H 'Content-Type: application/json' \
  -d '{"customerId":"C001","items":[{"productId":"P001","quantity":2,"unitPrice":150000},{"productId":"P002","quantity":1,"unitPrice":50000}]}'

echo "2. Waiting 8 seconds so all three independent workers can show their outcomes"
sleep 8

echo "3. Matching log entries"
docker compose logs --no-color order-service inventory-worker notification-worker analytics-worker
