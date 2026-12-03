package com.paymentlab.resilience;

import org.springframework.stereotype.Component;

/**
 * Module 7: a stand-in for a slow/unreliable external service (e.g. a fraud
 * scoring API). The `down` switch lets the demo make it fail on demand so the
 * circuit breaker around it can open.
 */
@Component
public class ExternalScoringClient {

    private volatile boolean down = false;

    public int score(String paymentId) {
        if (down) {
            throw new RuntimeException("external scoring service unavailable");
        }
        return Math.abs(paymentId.hashCode()) % 100;
    }

    public void setDown(boolean down) {
        this.down = down;
    }

    public boolean isDown() {
        return down;
    }
}
