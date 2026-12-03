# Module 5 — Thread pools & safe async: measurements

Bounded executor: core=max=2, queue=5 (capacity 7), AbortPolicy. Each record's
work sleeps 20 ms to saturate the pool. Same 100-event burst in each mode.

| Mode | Produced | Persisted | Rejected | **Lost** |
|---|---|---|---|---|
| `async-unsafe` | 100 | 39 | 61 | **61** |
| `async-safe` | 100 | 100 | 0 | **0** |

## Why
- **unsafe** acks the offset *then* hands the record to the executor. The listener
  races ahead and submits faster than 2 threads can drain; 61 submissions are
  rejected. But the offsets were already committed, so those 61 events are
  **gone** — no redelivery. `processed(39) + rejected(61) = 100`.
- **safe** submits then blocks on `Future.get()` before acking (caller-runs on
  rejection). Nothing is lost. Note rejected=0: waiting for completion throttles
  the listener to the pool's throughput, so the queue never overflows.

## The headline lesson
Handing a record to an in-memory executor is **not** processing it. Acking on
handoff turns at-least-once into lossy at-most-once. Making async safe forces you
to either (a) wait for completion before acking (what we did — correctness via
backpressure, no free parallelism) or (b) track per-offset completion and commit
only contiguous completed offsets (more complex; also breaks if you reorder work
within a partition). Real throughput comes from more partitions (Module 2), not
from fanning a single partition's records across threads.

## Reproduce
```
java -jar target/*.jar --app.processing.mode=async-unsafe --app.processing.delay-ms=20
java -jar target/*.jar --app.processing.mode=async-safe   --app.processing.delay-ms=20
# metrics: payment.events.processed, payment.processing.rejected, payment.processing.lost,
#          executor.active / executor.queued (tag name=payment.processing)
```
