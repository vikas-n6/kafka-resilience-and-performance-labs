package com.paymentlab.saga;

/** PaymentCompleted event carried through the outbox to the saga. */
public record SagaEventPayload(String eventId, String paymentId, String sku, int qty) {
}
