#!/usr/bin/env bash
set -euo pipefail

api_base="${API_BASE:-http://localhost:8080}"
email="${DEMO_USER_EMAIL:-demo@relayops.local}"
password="${DEMO_USER_PASSWORD:-relayops-demo}"

echo "[1/5] health"
curl --fail --silent "$api_base/health/ready" >/dev/null

echo "[2/5] login"
login_json="$(curl --fail --silent -X POST "$api_base/api/v1/auth/login" -H 'Content-Type: application/json' -d "{\"email\":\"$email\",\"password\":\"$password\"}")"
token="$(node -e 'const b=JSON.parse(process.argv[1]); process.stdout.write(b.data.access_token)' "$login_json")"

echo "[3/5] list incidents"
incidents_json="$(curl --fail --silent "$api_base/api/v1/incidents" -H "Authorization: Bearer $token")"
incident_id="$(node -e 'const b=JSON.parse(process.argv[1]); process.stdout.write(b.data[0].id)' "$incidents_json")"

echo "[4/5] idempotent message"
client_id="acceptance-$(date +%s)-$RANDOM"
message_body="{\"client_message_id\":\"$client_id\",\"content\":\"Phase 1 acceptance evidence\"}"
first="$(curl --fail --silent -X POST "$api_base/api/v1/incidents/$incident_id/messages" -H "Authorization: Bearer $token" -H 'Content-Type: application/json' -d "$message_body")"
second="$(curl --fail --silent -X POST "$api_base/api/v1/incidents/$incident_id/messages" -H "Authorization: Bearer $token" -H 'Content-Type: application/json' -d "$message_body")"
node -e 'const a=JSON.parse(process.argv[1]),b=JSON.parse(process.argv[2]); if(!a.created || b.created || a.data.event_id!==b.data.event_id) process.exit(1)' "$first" "$second"

echo "[5/5] cursor sync"
event_id="$(node -e 'process.stdout.write(JSON.parse(process.argv[1]).data.event_id)' "$first")"
events_json="$(curl --fail --silent "$api_base/api/v1/incidents/$incident_id/events?after_seq=0&limit=100" -H "Authorization: Bearer $token")"
node -e 'const b=JSON.parse(process.argv[1]); if(!b.data.some(e=>e.event_id===process.argv[2])) process.exit(1)' "$events_json" "$event_id"

echo "PASS: health, authentication, incident query, message idempotency and cursor sync"

