# Module 8 — Sync vs async gateway: observations

A simulated gateway (`SimulatedGateway`) with an idempotency-key ledger; async
charges fire a signed HMAC webhook back to `/api/gateway/callback`.

## Synchronous
`POST /api/gateway/sync-charge?amount=50&outcome=succeed` → returns the FINAL
status in one call: `status=SUCCEEDED` (version 1 after PENDING→SUCCEEDED).
`outcome=fail` → `FAILED`.

## Asynchronous
`POST /api/gateway/async-charge?amount=30` → **HTTP 202**, body `status=PENDING`.
- Immediately after 202: `status=PENDING` — **202 is "accepted", not "succeeded"**.
- ~300 ms later the webhook arrives → `status=SUCCEEDED`.

## Duplicate callbacks (dedup)
Hand-posted the same signed callback twice to a PENDING payment:

| Call | Response | Effect |
|---|---|---|
| 1st | `{"applied":true}` | PENDING → SUCCEEDED |
| 2nd | `{"applied":false}` | no-op (`gateway.callback.duplicates=1`) |

The guard is the conditional update `WHERE status='PENDING'` — the second call
matches 0 rows. Late/duplicate webhooks are safe.

## Authentication
Callback with a bad `X-Signature` → **HTTP 401**, payment untouched. The webhook
verifies an HMAC-SHA256 over the raw body (constant-time compare) before trusting it.

## Worker-thread async vs workflow async (the key distinction)
Running the gateway call on a background thread is still a *synchronous* business
flow — one request, one in-process answer, just off the request thread. The async
here is a genuinely asynchronous *business workflow*: we return 202, persist
PENDING, and the outcome is a separate inbound event (the webhook) that may arrive
seconds later, out of order, duplicated, or **never** (handled in Module 9).

## Reproduce
```
curl -s -XPOST "localhost:8080/api/gateway/sync-charge?amount=50&outcome=succeed"
curl -s -XPOST "localhost:8080/api/gateway/async-charge?amount=30"      # 202 + PENDING
curl -s localhost:8080/api/gateway/payment/<id>
# suppressCallback=true leaves it PENDING for manual/Module-9 handling
```
