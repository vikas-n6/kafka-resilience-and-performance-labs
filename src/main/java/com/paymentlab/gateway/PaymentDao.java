package com.paymentlab.gateway;

import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.core.namedparam.SqlParameterSource;
import org.springframework.stereotype.Repository;

import java.math.BigDecimal;
import java.util.List;

/**
 * payments table access. The key method is the CONDITIONAL status update: it
 * only transitions a row that is still in the expected state, and bumps the
 * version. That single WHERE clause is what makes duplicate webhook callbacks
 * and double reconciliation harmless.
 */
@Repository
public class PaymentDao {

    private final NamedParameterJdbcTemplate jdbc;

    public PaymentDao(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void insertPending(String paymentId, String idempotencyKey, BigDecimal amount, String currency) {
        jdbc.update("""
                INSERT INTO payments (payment_id, idempotency_key, amount, currency, status)
                VALUES (:id, :key, :amount, :currency, 'PENDING')
                """, new MapSqlParameterSource()
                .addValue("id", paymentId)
                .addValue("key", idempotencyKey)
                .addValue("amount", amount)
                .addValue("currency", currency));
    }

    /**
     * Transition only if currently in expectedStatus. Returns 1 if applied, 0 if
     * the row was already in another state (duplicate callback / lost race).
     */
    public int conditionalUpdateStatus(String paymentId, String expectedStatus,
                                       String newStatus, String gatewayRef) {
        return jdbc.update("""
                UPDATE payments
                   SET status = :newStatus,
                       gateway_ref = COALESCE(:ref, gateway_ref),
                       version = version + 1,
                       updated_at = now()
                 WHERE payment_id = :id AND status = :expected
                """, new MapSqlParameterSource()
                .addValue("id", paymentId)
                .addValue("expected", expectedStatus)
                .addValue("newStatus", newStatus)
                .addValue("ref", gatewayRef));
    }

    public Payment find(String paymentId) {
        var rows = jdbc.query("SELECT * FROM payments WHERE payment_id = :id",
                new MapSqlParameterSource("id", paymentId), PaymentDao::map);
        return rows.isEmpty() ? null : rows.get(0);
    }

    static Payment map(java.sql.ResultSet rs, int rowNum) throws java.sql.SQLException {
        return new Payment(
                rs.getString("payment_id"),
                rs.getString("idempotency_key"),
                rs.getBigDecimal("amount"),
                rs.getString("currency"),
                rs.getString("status"),
                rs.getString("gateway_ref"),
                rs.getInt("version"));
    }

    // ---- Module 9: reconciliation leasing ----

    /**
     * Lease up to `limit` stale PENDING payments for reconciliation.
     * FOR UPDATE SKIP LOCKED means a second worker/instance running the same
     * query concurrently gets a DISJOINT set — no double processing, no waiting.
     * Must run inside the caller's transaction so the row locks are held.
     */
    public List<Payment> leaseStalePending(int limit, int staleSeconds) {
        SqlParameterSource p = new MapSqlParameterSource()
                .addValue("limit", limit)
                .addValue("stale", staleSeconds);
        return jdbc.query("""
                SELECT * FROM payments
                 WHERE status = 'PENDING'
                   AND updated_at < now() - make_interval(secs => :stale)
                 ORDER BY updated_at
                 LIMIT :limit
                 FOR UPDATE SKIP LOCKED
                """, p, PaymentDao::map);
    }
}
