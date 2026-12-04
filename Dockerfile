# syntax=docker/dockerfile:1

# ---- Build stage (JDK 25) ----
FROM eclipse-temurin:25-jdk AS build
WORKDIR /app

# The pom pins JDK 25 via the maven-toolchains-plugin, which needs a
# toolchains.xml. Inside this JDK-25 image, point it at the image's JDK.
# (printf on one RUN line, so it works on both the legacy and BuildKit builders.)
RUN mkdir -p /root/.m2 && printf '%s' \
    '<?xml version="1.0"?><toolchains><toolchain><type>jdk</type><provides><version>25</version></provides><configuration><jdkHome>/opt/java/openjdk</jdkHome></configuration></toolchain></toolchains>' \
    > /root/.m2/toolchains.xml

# Cache dependencies first
COPY .mvn/ .mvn/
COPY mvnw pom.xml ./
RUN ./mvnw -q -B dependency:go-offline

# Build (tests run in CI, not in the image build; skip test compile for speed)
COPY src/ src/
RUN ./mvnw -q -B -Dmaven.test.skip=true package

# ---- Runtime stage (JRE 25) ----
FROM eclipse-temurin:25-jre AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

# Run as a non-root user
RUN useradd -r -u 1001 appuser
WORKDIR /app
COPY --from=build /app/target/kafka-performance-lab-0.0.1-SNAPSHOT.jar app.jar
USER appuser

EXPOSE 8080
ENV JAVA_OPTS="-XX:MaxRAMPercentage=75"

HEALTHCHECK --interval=15s --timeout=3s --start-period=40s --retries=5 \
  CMD curl -fsS http://localhost:8080/actuator/health/readiness || exit 1

ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar app.jar"]
