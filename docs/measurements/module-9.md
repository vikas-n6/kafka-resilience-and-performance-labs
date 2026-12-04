# Module 9 — Reconciliation: observations

A `@Scheduled` worker (plus a manual `/api/lab/reconcile`) leases stale PENDING
payments with `SELECT … FOR UPDATE SKIP LOCKED`, asks the gateway what happened
using the payment's STABLE idempotency_key, and conditionally transitions
PENDING → SUCCEEDED/FAILED.

## Resolving lost-callback payments
Created 5 payments with the callback suppressed (gateway ledger = SUCCEEDED) and
1 "orphan" PENDING the gateway has no record of. One reconcile pass:

```
{ "leased": 6, "succeeded": 5, "failed": 0, "leftUnknown": 1 }
```
- 5 lost-callback payments → **SUCCEEDED** (resolved from the gateway).
- orphan → **stays PENDING** (`UNKNOWN`). We NEVER mark an unknown outcome as
  FAILED, and we never re-charge with a new key — both could lose or duplicate money.

## SKIP LOCKED under concurrency
10 fresh stuck payments, two reconcile passes fired at the same instant:

| Pass | leased | succeeded | leftUnknown |
|---|---|---|---|
| A | 1 | 1 | 0 |
| B | 10 | 9 | 1 (leftover orphan) |

The passes leased **disjoint** rows (1 + 10 = 11 distinct = 10 new + 1 orphan);
every resolvable row was handled by exactly one pass (10 succeeded total), and
neither pass blocked the other. Without `SKIP LOCKED` the second pass would block
on the first's row locks (plain `FOR UPDATE`) or double-process (no locking). This
is what makes running N worker instances safe.

## The safety rules (why they matter)
- **Stable idempotency key** for the status lookup: asking "what happened to THIS
  charge?" — not starting a new one.
- **UNKNOWN ≠ FAILED**: leave it PENDING and retry; a timeout on our side says
  nothing about whether the gateway captured the money.
- **Conditional transition** (`WHERE status='PENDING'`) + version: a reconciler
  and a late webhook can race; only one wins, the other is a no-op (fencing).

## Reproduce
```
curl -s -XPOST "localhost:8080/api/gateway/async-charge?amount=20&suppressCallback=true"  # lost callback
curl -s -XPOST "localhost:8080/api/lab/orphan-pending"                                     # UNKNOWN
curl -s -XPOST "localhost:8080/api/lab/reconcile?staleSeconds=0"
```
