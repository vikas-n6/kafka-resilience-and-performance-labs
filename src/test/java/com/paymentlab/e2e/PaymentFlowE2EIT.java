package com.paymentlab.e2e;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.time.Instant;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.boot.test.context.SpringBootTest.WebEnvironment.RANDOM_PORT;

/**
 * End-to-end: the whole Spring Boot app against a real Kafka + Postgres
 * (Testcontainers, wired in by @ServiceConnection). Drives HTTP endpoints and
 * asserts the asynchronous Kafka → DB outcomes.
 */
@SpringBootTest(webEnvironment = RANDOM_PORT)
@Testcontainers
class PaymentFlowE2EIT {

    @Container
    @ServiceConnection
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:17-alpine");

    @Container
    @ServiceConnection
    static final org.testcontainers.kafka.ConfluentKafkaContainer KAFKA =
            new org.testcontainers.kafka.ConfluentKafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.8.0"))
                    .withStartupTimeout(Duration.ofSeconds(150));

    @Autowired TestRestTemplate rest;
    @Autowired JdbcTemplate jdbc;
    @Autowired ObjectMapper mapper;

    private static void await(String what, BooleanSupplier cond) {
        Instant deadline = Instant.now().plus(Duration.ofSeconds(30));
        while (Instant.now().isBefore(deadline)) {
            if (cond.getAsBoolean()) return;
            try { Thread.sleep(200); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
        fail("timed out waiting for: " + what);
    }

    private JsonNode postJson(String url) throws Exception {
        return mapper.readTree(rest.postForEntity(url, null, String.class).getBody());
    }

    @Test
    void paymentIsProducedConsumedAndPersisted() throws Exception {
        var headers = new org.springframework.http.HttpHeaders();
        headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
        var entity = new org.springframework.http.HttpEntity<>("{\"amount\":49.99,\"currency\":\"USD\"}", headers);
        JsonNode resp = mapper.readTree(rest.postForEntity("/api/payments", entity, String.class).getBody());
        String paymentId = resp.get("paymentId").asText();
        assertNotNull(paymentId);
        await("event persisted", () -> count("payment_events", "payment_id", paymentId) == 1);
    }

    @Test
    void duplicateEventPersistsOnce() throws Exception {
        JsonNode resp = postJson("/api/lab/duplicate?times=5");
        String paymentId = resp.get("paymentId").asText();
        await("duplicate deduped", () -> count("payment_events", "payment_id", paymentId) == 1);
        // let any further duplicates settle, then re-assert exactly one row
        try { Thread.sleep(500); } catch (InterruptedException ignored) { }
        assertEquals(1, count("payment_events", "payment_id", paymentId));
    }

    @Test
    void sagaCompensatesWhenInventoryInsufficient() throws Exception {
        JsonNode resp = postJson("/api/saga/checkout?sku=SKU-SCARCE&qty=5&amount=90");
        String paymentId = resp.get("paymentId").asText();
        assertEquals("SUCCEEDED", resp.get("status").asText(), "charged before inventory is checked");
        await("compensating refund", () ->
                "REFUND_INITIATED".equals(status(paymentId)));
    }

    private int count(String table, String col, String val) {
        Integer n = jdbc.queryForObject(
                "SELECT count(*) FROM " + table + " WHERE " + col + " = ?", Integer.class, val);
        return n == null ? 0 : n;
    }

    private String status(String paymentId) {
        var rows = jdbc.queryForList("SELECT status FROM payments WHERE payment_id = ?", String.class, paymentId);
        return rows.isEmpty() ? null : rows.get(0);
    }
}
