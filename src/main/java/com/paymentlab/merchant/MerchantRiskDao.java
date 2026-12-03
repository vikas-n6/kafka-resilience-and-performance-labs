package com.paymentlab.merchant;

import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

/**
 * Module 3: the "repeated read" bottleneck.
 *
 * Every consumed payment resolves its merchant's risk score from the 500k-row
 * merchants table. Until V3's index exists this is a sequential scan, and we do
 * it once PER EVENT -> the same hot merchants are scanned over and over. That is
 * exactly what a cache (MerchantRiskService) should eliminate.
 */
@Repository
public class MerchantRiskDao {

    private final NamedParameterJdbcTemplate jdbc;

    public MerchantRiskDao(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** The lookup every payment performs. Seq scan without V3's index. */
    public Integer findRiskScore(String merchantCode) {
        var params = new MapSqlParameterSource("code", merchantCode);
        return jdbc.queryForObject(
                "SELECT risk_score FROM merchants WHERE merchant_code = :code LIMIT 1",
                params, Integer.class);
    }

    /**
     * Connection-hogging variant for the pool-exhaustion experiment: holds the
     * JDBC connection for `seconds` via pg_sleep. Fire more of these concurrently
     * than the Hikari pool has connections and the extras fail with a connection
     * acquisition timeout.
     */
    public Integer blockingLookup(String merchantCode, double seconds) {
        var params = new MapSqlParameterSource()
                .addValue("code", merchantCode)
                .addValue("sec", seconds);
        return jdbc.queryForObject(
                "SELECT risk_score FROM merchants WHERE merchant_code = :code "
                        + "AND pg_sleep(:sec) IS NOT NULL LIMIT 1",
                params, Integer.class);
    }
}
