# Lemonpeel: Credit Ledger + Async Node Runner

Node.js + TypeScript + Express. In-memory state. Requires Node ≥ 22.18.

## Run

```bash
npm install
npm start
npm run demo
npm run concurrency
npm test
npm run typecheck
```

`FAIL_RATE=1 npm start` makes every provider job fail.

## Endpoints

| Method | Path | Body / Headers | Response |
|---|---|---|---|
| POST | `/nodes` | `{ userId, type, prompt }` | `201` node |
| POST | `/nodes/:id/run` | `Idempotency-Key` header | `202` new run · `200` replay · `402` insufficient credits · `409` key reused |
| POST | `/webhooks/provider` | `{ providerJobId, status, output?, error? }` | `200` · `202` unknown job · `400` invalid |
| GET | `/runs/:id` | — | run status, output, events, ledger entries |
| GET | `/users/:id/credits` | — | `{ available, reserved, spent }` |
| GET | `/users/:id/runs` | — | all runs, `pending` count |
| GET | `/users/:id/ledger` | — | audit entries, balances rebuilt from history |

## Implemented

**MUST**
- Reserve → capture → release
- Idempotent run requests
- Idempotent, order-safe webhooks
- Concurrency: exactly 10 of 25 accepted, `available ≥ 0`
- Submit failure releases the reservation

**STRETCH**
- Submit retries with backoff and max attempts
- Missing webhooks reconciled via `providerGetStatus`
- Max 3 in-flight runs per user, FIFO queue
- Audit trail

## Structure

```
src/config.ts
src/store.ts
src/ledger.ts
src/provider.ts
src/runner.ts
src/server.ts
scripts/demo.sh
scripts/concurrency.sh
test/runner.test.ts
```
