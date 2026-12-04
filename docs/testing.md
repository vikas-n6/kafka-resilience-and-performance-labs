# Testing

25 tests, three layers. Unit tests are pure and fast; integration/E2E use real
Postgres + Kafka via Testcontainers (because the code depends on Postgres-only
SQL: `ON CONFLICT`, `FOR UPDATE SKIP LOCKED`, `make_interval`, `pg_sleep`).

## Layout & how to run
| Layer | Naming | Plugin | Command | Docker? |
|---|---|---|---|---|
| Unit (Mockito) | `*Test` | Surefire | `./mvnw test` | no |
| Integration (Testcontainers Postgres) | `*IT` | Failsafe | `./mvnw verify` | yes |
| E2E (Testcontainers Kafka+Postgres) | `*IT` | Failsafe | `./mvnw verify` | yes |

- **Unit (16):** `PaymentValidatorTest` (transient/permanent/flaky classification),
  `WebhookSignerTest` (HMAC sign/verify), `GatewayServiceTest` (callback dedup),
  `SagaServiceTest` (reserve vs compensating refund).
- **Integration (6):** `PersistenceIT` — inbox `ON CONFLICT` dedup, conditional/
  fenced payment transitions, `leaseStalePending`, inventory no-oversell, outbox
  lease→publish, null-safe merchant lookup.
- **E2E (3):** `PaymentFlowE2EIT` — produce→consume→persist, duplicate-dedup,
  saga compensation (`SUCCEEDED`→`REFUND_INITIATED` on inventory failure).

## Running the container tests locally (colima)
This machine uses **colima** for the Docker daemon. Testcontainers (the Java
client + Ryuk) does not read Docker CLI contexts, so point it at colima's socket:

```bash
colima start --cpu 4 --memory 6
export DOCKER_HOST="unix://$HOME/.colima/default/docker.sock"
export TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE="/var/run/docker.sock"
./mvnw verify
```

In CI (GitHub Actions) Docker is at the default socket, so those exports aren't
needed there.

## Notes / gotchas hit while writing these
- **Kafka image:** `apache/kafka:3.9.0` fails its storage-format step under
  Testcontainers (`advertised.listeners cannot use 0.0.0.0`). Use
  `ConfluentKafkaContainer` (`confluentinc/cp-kafka:7.8.0`) instead.
- **@ServiceConnection + custom factories:** `@ServiceConnection` supplies the
  container's broker via `KafkaConnectionDetails`, NOT the
  `spring.kafka.bootstrap-servers` property. The saga producer/consumer therefore
  inject `KafkaConnectionDetails` (not `@Value`), or they'd hit `localhost:9092`.
