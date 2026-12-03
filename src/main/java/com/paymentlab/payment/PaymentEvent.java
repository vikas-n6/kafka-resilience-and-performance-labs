package com.paymentlab.payment;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * The message that travels over Kafka.
 *
 * This is the WIRE contract (what gets JSON-serialized onto the topic), kept
 * separate from any database row type. Keeping them separate matters later:
 * the event shape and the table shape evolve for different reasons.
 */
public record PaymentEvent(
        UUID eventId,       // unique id for THIS event instance (key for idempotency in Module 6)
        String paymentId,   // business id of the payment (stable across retries/attempts)
        String merchantCode,// Module 3: drives the merchant risk lookup (repeated read)
        BigDecimal amount,
        String currency,
        String status,      // INITIATED, PROCESSING, COMPLETED, FAILED, ...
        Instant eventTime
) {
}
