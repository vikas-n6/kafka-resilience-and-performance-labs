package com.paymentlab.persistence;

import com.paymentlab.gateway.Payment;
import com.paymentlab.gateway.PaymentDao;
import com.paymentlab.merchant.MerchantRiskDao;
import com.paymentlab.outbox.OutboxDao;
import com.paymentlab.payment.InboxDao;
import com.paymentlab.saga.InventoryDao;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.math.BigDecimal;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for the Postgres-specific SQL, against a real Postgres via
 * Testcontainers. No Spring context — DAOs are built directly on a
 * NamedParameterJdbcTemplate after Flyway applies the real migrations.
 */
@Testcontainers
class PersistenceIT {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:17-alpine");

    static NamedParameterJdbcTemplate jdbc;
    static InboxDao inboxDao;
    static PaymentDao paymentDao;
    static InventoryDao inventoryDao;
    static OutboxDao outboxDao;
    static MerchantRiskDao merchantRiskDao;

    @BeforeAll
    static void setup() {
        var ds = new DriverManagerDataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        ds.setDriverClassName("org.postgresql.Driver");
        Flyway.configure().dataSource(ds).locations("classpath:db/migration").load().migrate();
        jdbc = new NamedParameterJdbcTemplate(ds);
        inboxDao = new InboxDao(jdbc);
        paymentDao = new PaymentDao(jdbc);
        inventoryDao = new InventoryDao(jdbc);
        outboxDao = new OutboxDao(jdbc);
        merchantRiskDao = new MerchantRiskDao(jdbc);
    }

    @Test
    void inbox_registerIsIdempotent() {
        UUID id = UUID.randomUUID();
        assertEquals(1, inboxDao.register(id), "first registration inserts");
        assertEquals(0, inboxDao.register(id), "duplicate is a no-op (ON CONFLICT DO NOTHING)");
    }

    @Test
    void payment_conditionalUpdateOnlyFromExpectedState() {
        String pid = "pay_" + UUID.randomUUID().toString().substring(0, 8);
        paymentDao.insertPending(pid, "key_" + pid, new BigDecimal("12.00"), "USD");

        assertEquals(1, paymentDao.conditionalUpdateStatus(pid, "PENDING", "SUCCEEDED", "gw_1"));
        Payment p = paymentDao.find(pid);
        assertEquals("SUCCEEDED", p.status());
        assertEquals(1, p.version(), "version bumped by the update");

        // No longer PENDING -> a second transition (e.g. a late webhook) is a no-op.
        assertEquals(0, paymentDao.conditionalUpdateStatus(pid, "PENDING", "FAILED", "gw_2"));
        assertEquals("SUCCEEDED", paymentDao.find(pid).status());
    }

    @Test
    void payment_leaseStalePendingReturnsPending() {
        String pid = "pay_" + UUID.randomUUID().toString().substring(0, 8);
        paymentDao.insertPending(pid, "key_" + pid, new BigDecimal("1.00"), "USD");
        boolean found = paymentDao.leaseStalePending(1000, 0).stream()
                .anyMatch(p -> p.paymentId().equals(pid));
        assertTrue(found, "a PENDING payment is leasable");
    }

    @Test
    void inventory_conditionalDecrementNeverOversells() {
        String sku = "SKU-" + UUID.randomUUID().toString().substring(0, 8);
        jdbc.update("INSERT INTO inventory (sku, available) VALUES (:s, 3)",
                new MapSqlParameterSource("s", sku));

        assertEquals(0, inventoryDao.reserve(sku, 5), "insufficient -> rejected");
        assertEquals(3, inventoryDao.available(sku), "stock untouched on rejection");
        assertEquals(1, inventoryDao.reserve(sku, 2), "sufficient -> reserved");
        assertEquals(1, inventoryDao.available(sku));
        assertEquals(0, inventoryDao.reserve(sku, 2), "can't oversell the remaining 1");
        assertEquals(1, inventoryDao.available(sku));
    }

    @Test
    void outbox_insertLeaseAndMarkPublished() {
        String marker = "payload-" + UUID.randomUUID();
        outboxDao.insert("agg_1", "TestEvent", marker);

        var leased = outboxDao.leaseUnpublished(1000);
        var row = leased.stream().filter(e -> e.payload().equals(marker)).findFirst().orElseThrow();

        outboxDao.markPublished(row.id());
        boolean stillUnpublished = outboxDao.leaseUnpublished(1000).stream()
                .anyMatch(e -> e.payload().equals(marker));
        assertFalse(stillUnpublished, "published rows are not leased again");
    }

    @Test
    void merchantRisk_nullSafeForUnknownMerchant() {
        assertNotNull(merchantRiskDao.findRiskScore("M0000001"), "seeded merchant resolves");
        assertNull(merchantRiskDao.findRiskScore("NO-SUCH-MERCHANT"), "unknown -> null, not an exception");
    }
}
