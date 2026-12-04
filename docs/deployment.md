# Deployment (Phase 2)

Containerization, orchestration, probes, config/secrets, and CI — kept entirely
off `main`'s core logic. Build artifacts live on the `feature/deployment-readiness`
branch; nothing here changes how the app behaves locally.

## Image
Multi-stage `Dockerfile`: build on `eclipse-temurin:25-jdk` (with an in-image
`toolchains.xml` so the JDK-25-pinned pom builds), run on `eclipse-temurin:25-jre`
as a non-root user. A `HEALTHCHECK` curls the readiness probe.

```bash
docker build -t kafka-performance-lab:local .
```

## docker-compose (full local stack)
Postgres 17 + Kafka (cp-kafka, KRaft) + the app, with healthchecks and ordered
startup (`depends_on: condition: service_healthy`).

```bash
cp .env.example .env            # set DB_PASSWORD / WEBHOOK_SECRET
docker compose up -d
curl -s localhost:8080/actuator/health/readiness
docker compose down -v
```
Verified: stack comes up healthy, sync charge → SUCCEEDED, and a saga checkout of
a scarce SKU drives the full outbox→Kafka→saga→compensation to `REFUND_INITIATED`.

> On a machine using **colima** for Docker, the CLI works but Testcontainers (for
> `mvn verify`) needs `DOCKER_HOST` set — see `docs/testing.md`. `docker compose`
> itself works once colima is started.

## Configuration & secrets
The `docker` Spring profile (`application-docker.yml`) is activated by
`SPRING_PROFILES_ACTIVE=docker`. All environment-specific values come from env
vars via Spring's relaxed binding:

| Setting | Env var |
|---|---|
| DB URL / user / password | `SPRING_DATASOURCE_URL` / `_USERNAME` / `_PASSWORD` |
| Kafka brokers | `KAFKA_BOOTSTRAP` |
| Webhook HMAC secret | `APP_GATEWAY_WEBHOOK_SECRET` |

Secrets are never baked into the image or committed (`.env` is gitignored; k8s
uses a `Secret`).

## Probes & logging
- `management.endpoint.health.probes.enabled=true` exposes
  `/actuator/health/liveness` and `/actuator/health/readiness`; the readiness
  group includes the DB check.
- `logging.structured.format.console=ecs` emits ECS JSON logs for aggregation.
- Prometheus metrics at `/actuator/prometheus`.

## Kubernetes (optional)
`k8s/` has a `Deployment` (2 replicas — safe thanks to Module 9's
`SKIP LOCKED` leasing), `Service`, `ConfigMap`, and `Secret`, with
liveness/readiness/startup probes wired to the Actuator endpoints.

```bash
docker build -t <registry>/kafka-performance-lab:<tag> . && docker push <registry>/...
# set the image in k8s/deployment.yaml, then:
kubectl apply -f k8s/
```

## CI
`.github/workflows/ci.yml`: sets up JDK 25 + a Maven toolchain, runs `./mvnw
verify` (unit + integration + E2E via the runner's Docker), uploads test
reports, then builds the Docker image.
