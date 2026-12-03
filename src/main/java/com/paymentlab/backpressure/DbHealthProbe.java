package com.paymentlab.backpressure;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/**
 * Module 4: the health signal that drives backpressure.
 *
 * Healthy = a trivial query returns quickly. Unhealthy = the DB is unreachable,
 * the probe is slow (simulating an overloaded Postgres), OR we've forced it down
 * for a demo. The BackpressureManager polls this and pauses/resumes delivery.
 */
@Component
public class DbHealthProbe {

    private final JdbcTemplate jdbc;
    private final long maxHealthyMillis;

    private volatile boolean forcedDown = false;
    private volatile long lastProbeMillis = 0;

    public DbHealthProbe(JdbcTemplate jdbc,
                         @Value("${app.backpressure.max-healthy-probe-ms:200}") long maxHealthyMillis) {
        this.jdbc = jdbc;
        this.maxHealthyMillis = maxHealthyMillis;
    }

    public boolean isHealthy() {
        if (forcedDown) {
            return false;
        }
        long t0 = System.nanoTime();
        try {
            jdbc.queryForObject("SELECT 1", Integer.class);
        } catch (Exception e) {
            return false; // DB unreachable
        }
        lastProbeMillis = (System.nanoTime() - t0) / 1_000_000;
        return lastProbeMillis <= maxHealthyMillis;
    }

    public void setForcedDown(boolean forcedDown) {
        this.forcedDown = forcedDown;
    }

    public boolean isForcedDown() {
        return forcedDown;
    }

    public long getLastProbeMillis() {
        return lastProbeMillis;
    }
}
