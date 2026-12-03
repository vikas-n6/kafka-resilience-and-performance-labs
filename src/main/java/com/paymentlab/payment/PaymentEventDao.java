package com.paymentlab.payment;

import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;

/**
 * Explicit SQL via NamedParameterJdbcTemplate. No JPA, no hidden flushes —
 * you can see exactly one INSERT per consumed event. We will measure and
 * optimize this SQL directly in Module 3.
 */
@Repository
public class PaymentEventDao {

    private final NamedParameterJdbcTemplate jdbc;

    public PaymentEventDao(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    private static final String INSERT = """
            INSERT INTO payment_events
                (event_id, payment_id, merchant_code, risk_score, amount, currency, status,
                 event_time, kafka_partition, kafka_offset)
            VALUES
                (:eventId, :paymentId, :merchantCode, :riskScore, :amount, :currency, :status,
                 :eventTime, :partition, :offset)
            """;

    public void insert(PaymentEvent event, Integer riskScore, int partition, long offset) {
        var params = new MapSqlParameterSource()
                .addValue("eventId", event.eventId())
                .addValue("paymentId", event.paymentId())
                .addValue("merchantCode", event.merchantCode())
                .addValue("riskScore", riskScore)
                .addValue("amount", event.amount())
                .addValue("currency", event.currency())
                .addValue("status", event.status())
                .addValue("eventTime", Timestamp.from(event.eventTime()))
                .addValue("partition", partition)
                .addValue("offset", offset);
        jdbc.update(INSERT, params);
    }

    public long count() {
        Long c = jdbc.getJdbcTemplate().queryForObject("SELECT count(*) FROM payment_events", Long.class);
        return c == null ? 0 : c;
    }
}
