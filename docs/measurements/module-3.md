# Module 3 — Database performance: measurements

Real numbers from a local run (Apple Silicon, PostgreSQL 17.12, 500k-row
`merchants` table). Methodology: baseline → bottleneck → optimize → re-measure.
Numbers are machine-specific; the *ratios* and *shapes* are the lesson.

## 1. Missing index vs index (point lookup)
`SELECT risk_score FROM merchants WHERE merchant_code = ?`

| State | Plan | Execution time |
|---|---|---|
| No index, key absent/late | Parallel Seq Scan (500k rows) | **47.1 ms** |
| Index present | Index Scan | **0.78 ms** |

~60× for the worst case. Caveat worth saying out loud: for keys near the
physical start **with `LIMIT 1`**, a seq scan short-circuits and looks fast; and
with the whole table cached in RAM, repeated point seq scans are memory-speed.
Indexes pay off most when the row is far/absent, the table exceeds cache, or
under concurrency.

## 2. Caffeine cache over the repeated merchant read
300 payments across 10 hot merchants, cache ON:

| Metric | Value |
|---|---|
| Events processed | 300 |
| DB lookups that hit Postgres (`merchant.risk.db.lookup` COUNT) | **10** |
| Caffeine hits / misses | **290 / 10** |

Baseline (cache OFF) is 1 lookup per event = 300. Cache → 10. **30× fewer
reads.** Hit rate 96.7% (= (events − distinct merchants) / events after warmup).

## 3. Single-row vs batched INSERT (5000 rows)

| Mode | Wall-clock |
|---|---|
| One INSERT per row | **480 ms** |
| `batchUpdate` | **27 ms** |

**17.8×.** The cost is dominated by per-statement round-trips, not the writes.

## 4. HikariCP exhaustion + acquire timeout
Pool `maximum-pool-size=10`, `connection-timeout=3000ms`. Driver: 20 concurrent
connection-hogging queries each holding a connection 5 s.

| Outcome | Count |
|---|---|
| Acquired a connection and completed | **10** |
| Failed to acquire (timed out at 3 s) | **10** |

Failure: `CannotGetJdbcConnectionException: Failed to obtain JDBC Connection`.
Lesson: the pool is a hard ceiling; when every connection is held, the surplus
callers block up to `connection-timeout` and then fail fast — they do **not**
queue forever. Right-sizing the pool and *not holding connections during slow
work* (or caching the work away) is the fix.

## How to reproduce
```
# index: toggle in psql and EXPLAIN ANALYZE (see §1)
curl -s localhost:8080/actuator/metrics/merchant.risk.db.lookup   # DB hit count
curl -s "localhost:8080/actuator/metrics/cache.gets?tag=cache:merchantRisk&tag=result:hit"
curl -s -XPOST "localhost:8080/api/lab/seed-timing?count=5000"     # batch vs single
curl -s "localhost:8080/api/lab/exhaust?threads=20&holdSeconds=5"  # pool exhaustion
```
