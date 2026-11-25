# Kafka Performance & Resilience Lab

A hands-on, production-oriented lab for event-driven payment processing with Spring Boot + Kafka + PostgreSQL. Built module by module; see each module's commit/branch.

## Stack (Phase 1 — core, no Docker)

| | |
|---|---|
| Java | 25 (LTS) |
| Spring Boot | 3.5.15 |
| Messaging | Spring Kafka (Kafka 4.x broker, KRaft — no ZooKeeper) |
| Persistence | JDBC (`JdbcTemplate`) + PostgreSQL 17, Flyway migrations |
| Pooling / cache / resilience | HikariCP, Caffeine, Resilience4j (added in later modules) |
| Observability | Actuator + Micrometer |

### Why Spring Boot 3.5 (not 4.0)
Both run on Java 25. 3.5 is chosen for the maturity of the third-party ecosystem we depend on (notably the `resilience4j-spring-boot3` starter used in Module 7). Nothing here is Boot-3-specific; upgrading to Boot 4.x later is a small job. Trade-off: Boot 3.5 is past its free OSS support window, so a real production system today would target 4.x.

## JDK pinning (important)
This machine's `mvn` runs on JDK 23, which **cannot** compile `--release 25`. The project is pinned to JDK 25 via **Maven Toolchains**, so `./mvnw` always builds on 25 regardless of ambient `JAVA_HOME` — no per-command `export` needed.

Required once per machine — `~/.m2/toolchains.xml`:
```xml
<toolchains xmlns="http://maven.apache.org/TOOLCHAINS/1.1.0">
  <toolchain>
    <type>jdk</type>
    <provides><version>25</version><vendor>oracle</vendor></provides>
    <configuration><jdkHome>/Library/Java/JavaVirtualMachines/jdk-25.jdk/Contents/Home</jdkHome></configuration>
  </toolchain>
</toolchains>
```

## Prerequisites (macOS, Homebrew)
```bash
# PostgreSQL
brew install postgresql@17
export PATH="/opt/homebrew/opt/postgresql@17/bin:$PATH"
psql postgres -c "CREATE ROLE paymentlab LOGIN PASSWORD 'paymentlab';"
createdb -O paymentlab paymentlab

# Kafka (KRaft, no ZooKeeper)
brew install kafka
```

## Run the lab
```bash
# 1. start infrastructure
brew services start postgresql@17
brew services start kafka

# 2. run the app (builds + runs on JDK 25 via toolchain)
./mvnw spring-boot:run        # or: ./mvnw -DskipTests package && java -jar target/*.jar

# 3. exercise it
curl -s -XPOST localhost:8080/api/payments -H 'Content-Type: application/json' -d '{"amount": 49.99, "currency": "USD"}'
curl -s localhost:8080/api/payments/count
psql -U paymentlab -h localhost -d paymentlab -c "SELECT payment_id, status, kafka_partition, kafka_offset FROM payment_events ORDER BY id;"

# 4. stop infrastructure when done
brew services stop kafka postgresql@17
```

Health/metrics: `http://localhost:8080/actuator/health`, `/actuator/metrics`.

## Modules
1. **Kafka fundamentals** — producer → topic → consumer → Postgres (at-least-once). ← current
2–10. Consumer config & concurrency, DB performance, backpressure/pause-resume, thread pools, idempotency, retry/DLQ/circuit-breaker, sync vs async gateway, reconciliation, transactional outbox + saga.
