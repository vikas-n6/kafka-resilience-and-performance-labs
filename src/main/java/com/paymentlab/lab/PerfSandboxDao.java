package com.paymentlab.lab;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.util.List;

/**
 * Module 3: single-row vs batched INSERT.
 *
 * insertSingle issues N separate INSERT round-trips. insertBatch sends them in
 * one batched statement execution. The difference is dominated by network/
 * protocol round-trips, which is why batching wins big for bulk writes.
 */
@Repository
public class PerfSandboxDao {

    private final JdbcTemplate jdbc;

    public PerfSandboxDao(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void truncate() {
        jdbc.execute("TRUNCATE TABLE perf_sandbox");
    }

    /** One INSERT per row — N round trips to the database. */
    public void insertSingle(List<String> payloads) {
        for (String p : payloads) {
            jdbc.update("INSERT INTO perf_sandbox (payload) VALUES (?)", p);
        }
    }

    /** All rows in one batched execution. */
    public void insertBatch(List<String> payloads) {
        jdbc.batchUpdate(
                "INSERT INTO perf_sandbox (payload) VALUES (?)",
                payloads.stream().map(p -> new Object[]{p}).toList());
    }
}
