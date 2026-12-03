# Module 6 — Idempotency: measurements

Mechanism: `processed_events(event_id PK)` inbox + `INSERT ... ON CONFLICT DO
NOTHING`, with the registration and the business write in ONE `@Transactional`
method (`PaymentPersistenceService.persistIdempotent`).

## Run
`POST /api/lab/duplicate?times=6` publishes the **same** eventId 6 times.

| Check | Value | Expected |
|---|---|---|
| `payment_events` rows for the event | 1 | 1 |
| `processed_events` rows added | 1 | 1 |
| `payment.events.duplicates` counter | 5 | 5 |
| "DUPLICATE skipped" log lines | 5 | 5 |

6 deliveries → **persisted exactly once**, 5 recognized as replays.

## Why it is correct
- **One transaction.** `register()` and `insert()` commit together. There is no
  state where the event is marked processed but the business row is missing, or
  vice-versa. A crash before commit rolls back both; redelivery reprocesses once.
- **ON CONFLICT DO NOTHING**, not exception handling: returns 0 on a replay (no
  thrown error, no poisoned transaction), 1 on first sight.
- **Concurrent duplicates** are handled by the unique index itself — if two
  threads register the same id simultaneously, exactly one gets 1, the other 0.
- The Kafka key is `paymentId`, so all copies of one event land on the same
  partition and are seen by the same consumer thread; the DB guarantee covers
  the cross-instance / rebalance cases too.

## Reproduce
```
curl -s -XPOST "localhost:8080/api/lab/duplicate?times=6"
psql ... -c "SELECT count(*) FROM processed_events;"
curl -s localhost:8080/actuator/metrics/payment.events.duplicates
```
