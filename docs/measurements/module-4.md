# Module 4 — Backpressure & pause/resume: observations

Mechanism: a `@Scheduled` control loop (500 ms) reads `DbHealthProbe` and
pauses/resumes every listener container via `KafkaListenerEndpointRegistry`.

## Run
1. Start healthy. `POST /api/lab/db-health?state=down` → within ~2 control ticks
   `backpressure.paused = 1`.
2. Produce 100 events while paused.
3. `kafka-consumer-groups --describe` (paused):

   | partition | LAG | CONSUMER-ID present? |
   |---|---|---|
   | 0 | 26 | yes |
   | 1 | 30 | yes |
   | 2 | 44 | yes |
   | **total** | **100** | — |

4. `POST /api/lab/db-health?state=up` → resumed in ~6 ticks; lag drained to
   **0/0/0**; all 100 persisted. Counters: `pause.total=1`, `resume.total=1`.

## What this proves (and the traps the brief flags)
- **Buffering happens in Kafka, not the heap.** The 100 un-consumed events show
  up as *consumer lag* (100), not as a growing in-memory queue. That is the
  whole point of pausing the container instead of accepting into an unbounded
  `BlockingQueue`.
- **Paused ≠ out of the group.** Every partition kept a live `CONSUMER-ID`
  throughout. `pause()` keeps `poll()` running (heartbeats continue), so there
  is **no rebalance**; `poll()` just returns no new records.
- **In-flight records still complete.** Records already returned by the last
  `poll()` before the pause took effect are processed; pause only withholds
  records fetched afterwards.
- **It is NOT a rate limiter.** Pause/resume is all-or-nothing — deliver fully,
  or not at all. It cannot hold throughput at, say, exactly 500 TPS. For the
  "producer 1000/s vs DB 500/s" problem it prevents overload and lets the DB
  recover, but precise shaping needs a token bucket / Semaphore on top (Module 5
  bounds concurrency; true rate limiting is a separate tool).

## Reproduce
```
curl -s localhost:8080/api/lab/backpressure
curl -s -XPOST "localhost:8080/api/lab/db-health?state=down"   # pause
curl -s -XPOST "localhost:8080/api/lab/db-health?state=up"     # resume
kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group payment-service
```
