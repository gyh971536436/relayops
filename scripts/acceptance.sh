#!/usr/bin/env bash
# acceptance.sh 对本地服务栈执行可复现的 HTTP 冒烟验收。
set -euo pipefail

api_base="${API_BASE:-http://localhost:8080}"
email="${DEMO_USER_EMAIL:-demo@relayops.local}"
password="${DEMO_USER_PASSWORD:-relayops-demo}"

alert_token="${ALERT_WEBHOOK_TOKEN:-local-alert-webhook-secret}"
approval_output="$(mktemp)"
trap 'rm -f "$approval_output"' EXIT

echo "[1/10] health"
curl --fail --silent "$api_base/health/ready" >/dev/null

echo "[2/10] login"
login_json="$(curl --fail --silent -X POST "$api_base/api/v1/auth/login" -H 'Content-Type: application/json' -d "{\"email\":\"$email\",\"password\":\"$password\"}")"
token="$(node -e 'const b=JSON.parse(process.argv[1]); process.stdout.write(b.data.access_token)' "$login_json")"

echo "[3/10] list incidents"
incidents_json="$(curl --fail --silent "$api_base/api/v1/incidents" -H "Authorization: Bearer $token")"
incident_id="$(node -e 'const b=JSON.parse(process.argv[1]); process.stdout.write(b.data[0].id)' "$incidents_json")"

echo "[4/10] idempotent message"
client_id="acceptance-$(date +%s)-$RANDOM"
message_body="{\"client_message_id\":\"$client_id\",\"content\":\"Phase 1 acceptance evidence\"}"
first="$(curl --fail --silent -X POST "$api_base/api/v1/incidents/$incident_id/messages" -H "Authorization: Bearer $token" -H 'Content-Type: application/json' -d "$message_body")"
second="$(curl --fail --silent -X POST "$api_base/api/v1/incidents/$incident_id/messages" -H "Authorization: Bearer $token" -H 'Content-Type: application/json' -d "$message_body")"
node -e 'const a=JSON.parse(process.argv[1]),b=JSON.parse(process.argv[2]); if(!a.created || b.created || a.data.event_id!==b.data.event_id) process.exit(1)' "$first" "$second"

echo "[5/10] cursor sync"
event_id="$(node -e 'process.stdout.write(JSON.parse(process.argv[1]).data.event_id)' "$first")"
events_json="$(curl --fail --silent "$api_base/api/v1/incidents/$incident_id/events?after_seq=0&limit=100" -H "Authorization: Bearer $token")"
node -e 'const b=JSON.parse(process.argv[1]); if(!b.data.some(e=>e.event_id===process.argv[2])) process.exit(1)' "$events_json" "$event_id"

echo "[6/10] idempotent alert webhook"
alert_fingerprint="acceptance-alert-$(date +%s)-$RANDOM"
alert_body="{\"source\":\"acceptance\",\"fingerprint\":\"$alert_fingerprint\",\"status\":\"FIRING\",\"title\":\"order-service acceptance alert\",\"severity\":\"SEV1\",\"service_name\":\"order-service\",\"environment\":\"staging\",\"labels\":{\"version\":\"v42\"}}"
alert_first="$(curl --fail --silent -X POST "$api_base/internal/v1/alerts" -H "X-RelayOps-Alert-Token: $alert_token" -H 'Content-Type: application/json' -d "$alert_body")"
alert_second="$(curl --fail --silent -X POST "$api_base/internal/v1/alerts" -H "X-RelayOps-Alert-Token: $alert_token" -H 'Content-Type: application/json' -d "$alert_body")"
node -e 'const a=JSON.parse(process.argv[1]).data,b=JSON.parse(process.argv[2]).data; if(!a.created_incident || b.created_incident || b.changed || a.incident.id!==b.incident.id) process.exit(1)' "$alert_first" "$alert_second"

echo "[7/10] durable agent task"
alert_incident_id="$(node -e 'process.stdout.write(JSON.parse(process.argv[1]).data.incident.id)' "$alert_first")"
curl --fail --silent -X POST "$api_base/api/v1/incidents/$alert_incident_id/agent-runs" -H "Authorization: Bearer $token" -H 'Content-Type: application/json' -d '{}' >/dev/null
run_status=""
for _ in $(seq 1 30); do
  run_json="$(curl --fail --silent "$api_base/api/v1/incidents/$alert_incident_id/agent-runs/latest" -H "Authorization: Bearer $token")"
  run_status="$(node -e 'process.stdout.write(JSON.parse(process.argv[1]).data.status)' "$run_json")"
  case "$run_status" in
    WAITING_APPROVAL|SUCCEEDED|PARTIAL) break ;;
    FAILED|TIMED_OUT|CANCELLED) echo "agent run ended with $run_status" >&2; exit 1 ;;
  esac
  sleep 1
done
case "$run_status" in
  WAITING_APPROVAL|SUCCEEDED|PARTIAL) ;;
  *) echo "agent run did not complete, status=$run_status" >&2; exit 1 ;;
esac

run_id="$(node -e 'process.stdout.write(JSON.parse(process.argv[1]).data.run_id)' "$run_json")"
echo "[8/10] trace and metrics"
trace_json="$(curl --fail --silent "$api_base/api/v1/agent-runs/$run_id/trace" -H "Authorization: Bearer $token")"
node -e 'if(JSON.parse(process.argv[1]).data.length<2) process.exit(1)' "$trace_json"
curl --fail --silent "$api_base/metrics" | grep -q relayops_http_requests_total

echo "[9/10] asynchronous approval and execution"
if [ "$run_status" = "WAITING_APPROVAL" ]; then
  remediation_json="$(curl --fail --silent "$api_base/api/v1/incidents/$alert_incident_id/remediation" -H "Authorization: Bearer $token")"
  approval_id="$(node -e 'process.stdout.write(JSON.parse(process.argv[1]).data.approval.approval_id)' "$remediation_json")"
  approval_version="$(node -e 'process.stdout.write(String(JSON.parse(process.argv[1]).data.approval.version))' "$remediation_json")"
  approval_code="$(curl --silent --output "$approval_output" --write-out '%{http_code}' -X POST "$api_base/api/v1/approvals/$approval_id/decision" -H "Authorization: Bearer $token" -H 'Content-Type: application/json' -d "{\"decision\":\"APPROVED\",\"expected_version\":$approval_version,\"reason\":\"acceptance approval\"}")"
  [ "$approval_code" = "202" ]
  tool_status=""
  for _ in $(seq 1 30); do
    remediation_json="$(curl --fail --silent "$api_base/api/v1/incidents/$alert_incident_id/remediation" -H "Authorization: Bearer $token")"
    tool_status="$(node -e 'process.stdout.write(JSON.parse(process.argv[1]).data.tool_call.status)' "$remediation_json")"
    case "$tool_status" in SUCCEEDED|FAILED_FINAL|UNKNOWN_OUTCOME) break;; esac
    sleep 1
  done
  [ "$tool_status" = "SUCCEEDED" ]
fi

echo "[10/10] evaluation-safe services"
curl --fail --silent http://localhost:8000/metrics | grep -q relayops_agent_events_total

echo "PASS: collaboration, alert, durable agent, trace, metrics and asynchronous execution"
