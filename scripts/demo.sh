#!/usr/bin/env bash
# Demo script from the assignment. Starts/stops the server itself.
#   1. create an image node and a video node for u1
#   2. run the image node twice with the same Idempotency-Key -> one run, one reservation
#   3. run the 25-way concurrency script -> available >= 0
#   4. restart with FAIL_RATE=1 -> every reservation is released
#   5. available + reserved + spent = 100
set -uo pipefail
cd "$(dirname "$0")/.."
API=localhost:3000
LOG_DIR=${LOG_DIR:-$(mktemp -d)}
FAILURES=0
SERVER_PID=""

bold() { printf '\n\033[1m%s\033[0m\n' "$*"; }
check() { # check "<description>" <condition-exit-code>
  if [ "$2" -eq 0 ]; then printf '  \033[32mPASS\033[0m %s\n' "$1"; else printf '  \033[31mFAIL\033[0m %s\n' "$1"; FAILURES=$((FAILURES+1)); fi
}

start_server() { # start_server <FAIL_RATE>
  stop_server
  FAIL_RATE="$1" node src/server.ts > "$LOG_DIR/server-failrate-$1.log" 2>&1 &
  SERVER_PID=$!
  for _ in $(seq 1 50); do curl -sf "$API/health" >/dev/null && return 0; sleep 0.1; done
  echo "server did not start; see $LOG_DIR"; exit 1
}
stop_server() { [ -n "$SERVER_PID" ] && kill "$SERVER_PID" 2>/dev/null && wait "$SERVER_PID" 2>/dev/null; SERVER_PID=""; }
trap stop_server EXIT

wait_settled() { # poll until no run is pending (reconciler handles lost webhooks)
  for _ in $(seq 1 120); do
    [ "$(curl -s "$API/users/u1/runs" | jq .pending)" = "0" ] && return 0; sleep 0.5
  done; return 1
}

credits() { curl -s "$API/users/u1/credits"; }

concurrency() { # 25 parallel runs of n1, prints "accepted rejected"
  local out; out=$(mktemp)
  for i in $(seq 1 25); do
    curl -s -o /dev/null -w "%{http_code}\n" -X POST "$API/nodes/n1/run" -H "Idempotency-Key: k$i" >> "$out" &
  done; wait
  echo "$(grep -c '^202$' "$out") $(grep -c '^402$' "$out")"
}

if lsof -iTCP:3000 -sTCP:LISTEN >/dev/null 2>&1; then echo "port 3000 is busy; stop the running server first"; exit 1; fi

# ─────────────────────────────────────────────────────────────────────────────
bold "Starting server (FAIL_RATE=0.2)"
start_server 0.2
credits; echo

bold "1. Create an image node and a video node for u1"
curl -s -X POST "$API/nodes" -H 'content-type: application/json' -d '{"userId":"u1","type":"image","prompt":"a lemon on a canvas"}'; echo
curl -s -X POST "$API/nodes" -H 'content-type: application/json' -d '{"userId":"u1","type":"video","prompt":"a lemon being peeled"}'; echo

bold "2. Run the image node twice with the same Idempotency-Key"
A=$(curl -s -X POST "$API/nodes/n1/run" -H "Idempotency-Key: demo-1")
B=$(curl -s -X POST "$API/nodes/n1/run" -H "Idempotency-Key: demo-1")
echo "first:  $(echo "$A" | jq -c '{runId,status,cost}')"
echo "second: $(echo "$B" | jq -c '{runId,status,cost}')"
C=$(credits); echo "credits: $C"
[ "$(echo "$A" | jq -r .runId)" = "$(echo "$B" | jq -r .runId)" ]; check "same runId returned for both requests" $?
[ "$(echo "$C" | jq '.reserved + .spent')" = "10" ]; check "exactly one reservation (10 credits) taken" $?

bold "3. Concurrency: 25 parallel runs of n1 (10 credits each)"
read -r OK REJ <<< "$(concurrency)"
C=$(credits); echo "accepted=$OK rejected=$REJ credits: $C"
echo "  (the demo-1 run from step 2 still holds/spent 10, so ~9 fit here; scripts/concurrency.sh shows exactly 10 on a fresh server)"
[ "$(echo "$C" | jq '.available >= 0')" = "true" ]; check "available >= 0" $?
[ $((OK + REJ)) -eq 25 ]; check "every request either accepted (202) or cleanly rejected (402)" $?

bold "   ...waiting for the provider to settle every run (webhooks + reconciliation)"
wait_settled; check "no run left pending" $?
curl -s "$API/users/u1/runs" | jq -c '.byStatus'
C=$(credits); echo "credits: $C"
[ "$(echo "$C" | jq '.reserved')" = "0" ]; check "nothing stuck in reserved" $?
[ "$(echo "$C" | jq '.available + .reserved + .spent')" = "100" ]; check "available + reserved + spent = 100" $?
L=$(curl -s "$API/users/u1/ledger")
[ "$(echo "$L" | jq .consistent)" = "true" ]; check "balances rebuilt from ledger history match" $?
[ "$(echo "$C" | jq .spent)" = "$(curl -s "$API/users/u1/runs" | jq '[.runs[] | select(.status=="succeeded") | .cost] | add // 0')" ]
check "spent == sum(cost of succeeded runs)" $?

# ─────────────────────────────────────────────────────────────────────────────
bold "4. Restart with FAIL_RATE=1"
start_server 1
curl -s -X POST "$API/nodes" -H 'content-type: application/json' -d '{"userId":"u1","type":"image","prompt":"a lemon on a canvas"}' >/dev/null
curl -s -X POST "$API/nodes" -H 'content-type: application/json' -d '{"userId":"u1","type":"video","prompt":"a lemon being peeled"}' >/dev/null
curl -s -X POST "$API/nodes/n2/run" -H "Idempotency-Key: video-1" | jq -c '{runId,status,cost}'
read -r OK REJ <<< "$(concurrency)"
echo "accepted=$OK rejected=$REJ credits right after: $(credits)"
bold "   ...waiting for every run to fail"
wait_settled; check "no run left pending" $?
curl -s "$API/users/u1/runs" | jq -c '.byStatus'

bold "5. GET /users/u1/credits"
C=$(credits); echo "$C"
[ "$(echo "$C" | jq '.reserved')" = "0" ]; check "every reservation released (reserved = 0)" $?
[ "$(echo "$C" | jq '.spent')" = "0" ]; check "nothing charged (spent = 0)" $?
[ "$(echo "$C" | jq '.available + .reserved + .spent')" = "100" ]; check "available + reserved + spent = 100" $?
[ "$(curl -s "$API/users/u1/ledger" | jq .consistent)" = "true" ]; check "ledger history consistent" $?

bold "Done: $FAILURES failure(s). Server logs: $LOG_DIR"
exit $FAILURES
