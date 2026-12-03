# Module 7 — Retry, DLQ, Circuit breaker: measurements

## Retry + Dead Letter Topic
`DefaultErrorHandler` with `ExponentialBackOff(500ms, x2, max 4s, maxAttempts 4)`
+ `DeadLetterPublishingRecoverer` → `payments.events.DLT`. `PermanentException`
is registered non-retryable.

Inject one of each (`POST /api/lab/inject?type=...`):

| Injected | Classification | Outcome | DLT? |
|---|---|---|---|
| `poison` (PermanentException) | non-retryable | **straight to DLT**, 0 retries | yes |
| `flakyx` (always TransientException) | retryable | retries exhausted → DLT | yes |
| `flaky` (TransientException once) | retryable | **recovers on retry**, persisted | no |

Result: **DLT delta = 2** (poison + flakyx), **FLAKY row +1** (recovered). DLT
headers carried the cause (`poison message…`, `always-transient…`).

## Circuit breaker (Resilience4j)
Config: count window 10, min 5 calls, 50% failure threshold, 2s open, 3 half-open
trials. Driver: `GET /api/lab/cb-call?n=` around a toggleable dependency.

| Phase | Result |
|---|---|
| dependency down, 10 calls | ok=0, **failed=5**, **notPermittedFastFail=5**, state=**OPEN** |
| dependency up, probe | after ~2s → HALF_OPEN → 3 trials ok → state=**CLOSED** |

The 5 fast-fails are the point: once OPEN, calls don't even touch the failing
dependency — no threads pile up waiting on it.

## Two bugs I hit and fixed (honest log)
1. **DLT went to a void.** The library default destination here is
   `payments.events-dlt`, not the `payments.events.DLT` I created and monitored —
   dead letters were published to an unread/nonexistent topic
   (`UNKNOWN_TOPIC_OR_PARTITION`). Fix: an explicit destination resolver
   `rec.topic()+".DLT"`, same partition.
2. **Unknown merchant crashed processing.** After a flaky event recovered, the
   risk lookup for its sentinel merchant used `queryForObject`, which throws
   `IncorrectResultSize (expected 1, actual 0)` on no row — so it never
   persisted and eventually dead-lettered with the wrong cause. Fix: null-safe
   lookup (`queryForList` → first-or-null). Good latent-bug catch.

## When retry makes an outage WORSE
Retrying a *permanent* failure is pure waste and blocks the partition — hence the
non-retryable classification. And blind retries against a struggling dependency
amplify load (retry storms); that is exactly what the circuit breaker guards
against by failing fast while the dependency recovers.

## Reproduce
```
curl -s -XPOST "localhost:8080/api/lab/inject?type=poison&times=1"
curl -s -XPOST "localhost:8080/api/lab/inject?type=flakyx&times=1"
curl -s -XPOST "localhost:8080/api/lab/inject?type=flaky&times=1"
curl -s localhost:8080/actuator/metrics/payment.dlt.received
curl -s -XPOST "localhost:8080/api/lab/cb-dependency?state=down"; curl -s "localhost:8080/api/lab/cb-call?n=10"
curl -s -XPOST "localhost:8080/api/lab/cb-dependency?state=up";   curl -s "localhost:8080/api/lab/cb-call?n=3"
```
