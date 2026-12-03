package com.paymentlab.resilience;

/**
 * A failure that will NEVER succeed on retry: malformed payload, validation
 * failure, unknown enum — a "poison" message. Retrying it just wastes time and
 * blocks the partition, so it must go straight to the DLT.
 */
public class PermanentException extends RuntimeException {
    public PermanentException(String message) {
        super(message);
    }
}
