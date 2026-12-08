#!/usr/bin/env bash
# The MUST concurrency check, verbatim, against an already-running FRESH server
# (u1 = 100 credits). Creates n1 if needed.
API=localhost:3000
curl -s "$API/nodes/n1" | grep -q '"id"' || \
  curl -s -X POST "$API/nodes" -H 'content-type: application/json' -d '{"userId":"u1","type":"image","prompt":"a lemon"}' >/dev/null

# u1 has 100 credits, node n1 is an image (10 credits)
for i in $(seq 1 25); do
  curl -s -X POST localhost:3000/nodes/n1/run -H "Idempotency-Key: k$i" &
done; wait
echo
curl -s localhost:3000/users/u1/credits
echo
