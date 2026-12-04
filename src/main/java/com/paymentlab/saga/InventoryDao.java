package com.paymentlab.saga;

import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class InventoryDao {

    private final NamedParameterJdbcTemplate jdbc;

    public InventoryDao(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Atomic conditional decrement: reserves only if enough stock. Returns 1 if
     * reserved, 0 if insufficient — the condition and the write are one statement,
     * so concurrent reservations can't oversell.
     */
    public int reserve(String sku, int qty) {
        return jdbc.update("""
                UPDATE inventory SET available = available - :qty
                 WHERE sku = :sku AND available >= :qty
                """, new MapSqlParameterSource().addValue("sku", sku).addValue("qty", qty));
    }

    public Integer available(String sku) {
        var rows = jdbc.queryForList("SELECT available FROM inventory WHERE sku = :sku",
                new MapSqlParameterSource("sku", sku), Integer.class);
        return rows.isEmpty() ? null : rows.get(0);
    }
}
