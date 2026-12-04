package com.paymentlab.outbox;

import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.util.List;

/**
 * Module 10: outbox access.
 *
 * insert() is called INSIDE the business transaction, so the event and the
 * business change commit together (or not at all). leaseUnpublished() uses
 * SELECT ... FOR UPDATE SKIP LOCKED so multiple publisher instances don't
 * publish the same row.
 */
@Repository
public class OutboxDao {

    private final NamedParameterJdbcTemplate jdbc;

    public OutboxDao(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void insert(String aggregateId, String eventType, String payload) {
        jdbc.update("""
                INSERT INTO outbox (aggregate_id, event_type, payload)
                VALUES (:agg, :type, :payload)
                """, new MapSqlParameterSource()
                .addValue("agg", aggregateId)
                .addValue("type", eventType)
                .addValue("payload", payload));
    }

    public List<OutboxEvent> leaseUnpublished(int limit) {
        return jdbc.query("""
                SELECT id, aggregate_id, event_type, payload
                  FROM outbox
                 WHERE published_at IS NULL
                 ORDER BY id
                 LIMIT :limit
                 FOR UPDATE SKIP LOCKED
                """, new MapSqlParameterSource("limit", limit),
                (rs, n) -> new OutboxEvent(
                        rs.getLong("id"), rs.getString("aggregate_id"),
                        rs.getString("event_type"), rs.getString("payload")));
    }

    public void markPublished(long id) {
        jdbc.update("UPDATE outbox SET published_at = now() WHERE id = :id",
                new MapSqlParameterSource("id", id));
    }

    public long unpublishedCount() {
        Long c = jdbc.getJdbcTemplate().queryForObject(
                "SELECT count(*) FROM outbox WHERE published_at IS NULL", Long.class);
        return c == null ? 0 : c;
    }
}
