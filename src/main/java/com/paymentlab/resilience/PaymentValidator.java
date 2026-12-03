package com.paymentlab.resilience;

import com.paymentlab.payment.PaymentEvent;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Module 7: fault injection for the retry/DLQ demo, keyed off a sentinel
 * merchantCode so we can drive it from the producer:
 *   POISON  -> PermanentException every time        (non-retryable -> DLT now)
 *   FLAKY   -> TransientException the first N tries  (retryable -> recovers)
 *   FLAKYX  -> TransientException every time         (retryable -> exhausts -> DLT)
 * Anything else validates fine.
 *
 * Attempt counts are per eventId so retries of the same record progress.
 */
@Component
public class PaymentValidator {

    private final int flakyFailTimes;
    private final ConcurrentHashMap<UUID, AtomicInteger> attempts = new ConcurrentHashMap<>();

    public PaymentValidator(@Value("${app.resilience.flaky-fail-times:1}") int flakyFailTimes) {
        this.flakyFailTimes = flakyFailTimes;
    }

    public void validate(PaymentEvent event) {
        switch (event.merchantCode()) {
            case "POISON" -> throw new PermanentException("poison message eventId=" + event.eventId());
            case "FLAKYX" -> throw new TransientException("always-transient eventId=" + event.eventId());
            case "FLAKY" -> {
                int n = attempts.computeIfAbsent(event.eventId(), k -> new AtomicInteger()).incrementAndGet();
                if (n <= flakyFailTimes) {
                    throw new TransientException("transient failure attempt " + n + " eventId=" + event.eventId());
                }
                // recovered on attempt n > flakyFailTimes
            }
            default -> { /* valid */ }
        }
    }
}
