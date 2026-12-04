# Module 10 — Transactional outbox + saga: observations

## Transactional outbox
`SagaService.checkout()` charges the payment AND inserts the `PaymentCompleted`
outbox row in ONE `@Transactional` unit — impossible to be "paid but no event" or
"event but not paid". `OutboxPublisher` (@Scheduled, SKIP LOCKED) ships rows to
Kafka and stamps `published_at`.

Run: two checkouts → `outbox.published=2`, **0 unpublished remaining**.

Publisher crash semantics: the Kafka send and the DB commit are not one atomic
unit, so a crash between them leaves the row unpublished → re-sent next tick →
duplicate. The saga consumer dedups via the `processed_events` inbox (Module 6),
so duplicate publication is harmless.

## Saga: payment succeeds, inventory fails → compensation

| Checkout | Payment after checkout | Inventory | Final payment | Stock |
|---|---|---|---|---|
| SKU-ABUNDANT ×2 | SUCCEEDED | reserved | SUCCEEDED | 1000 → **998** |
| SKU-SCARCE ×5 (stock 1) | SUCCEEDED (charged) | **fails** | **REFUND_INITIATED** | stays **1** (no oversell) |

Counters: `saga.inventory.reserved=1`, `saga.compensation.refund=1`.

## Why this is a compensation, not a delete
The payment genuinely succeeded — money moved at the gateway — BEFORE inventory
was checked. When the reservation fails you cannot "undo" by deleting the
PaymentCompleted event; that event is a true record of something that happened.
The correct response is a new business action that semantically reverses the
effect: **initiate a refund** (`SUCCEEDED → REFUND_INITIATED`). The conditional
update keeps it idempotent, and the inventory decrement is itself a conditional
`available >= qty` so concurrent reservations can't oversell.

## Reproduce
```
curl -s -XPOST "localhost:8080/api/saga/checkout?sku=SKU-ABUNDANT&qty=2&amount=40"
curl -s -XPOST "localhost:8080/api/saga/checkout?sku=SKU-SCARCE&qty=5&amount=90"
curl -s localhost:8080/api/saga/inventory/SKU-SCARCE
curl -s localhost:8080/api/gateway/payment/<id>     # -> REFUND_INITIATED
curl -s localhost:8080/actuator/metrics/outbox.published
```
