package com.paymentlab.resilience;

/**
 * A failure that MIGHT succeed if retried: timeouts, deadlocks, a dependency
 * briefly unavailable. The error handler retries these with backoff.
 */
public class TransientException extends RuntimeException {
    public TransientException(String message) {
        super(message);
    }
}
