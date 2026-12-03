package com.paymentlab.payment;

import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.util.UUID;

/**
 * Module 6: the idempotency inbox.
 *
 * register() uses INSERT ... ON CONFLICT DO NOTHING so it never throws on a
 * duplicate — it returns 1 for a first-time event and 0 for a replay. This also
 * handles CONCURRENT duplicates: if two threads register the same event_id at
 * once, the unique index lets exactly one win and the other gets 0.
 */
@Repository
public class InboxDao {

    private final NamedParameterJdbcTemplate jdbc;

    public InboxDao(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** @return 1 if newly registered, 0 if this event was already processed. */
    public int register(UUID eventId) {
        return jdbc.update(
                "INSERT INTO processed_events (event_id) VALUES (:id) "
                        + "ON CONFLICT (event_id) DO NOTHING",
                new MapSqlParameterSource("id", eventId));
    }

    public long count() {
        Long c = jdbc.getJdbcTemplate().queryForObject(
                "SELECT count(*) FROM processed_events", Long.class);
        return c == null ? 0 : c;
    }
}
