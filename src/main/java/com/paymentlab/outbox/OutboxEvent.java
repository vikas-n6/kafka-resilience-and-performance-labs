package com.paymentlab.outbox;

/** A leased outbox row awaiting publication. */
public record OutboxEvent(long id, String aggregateId, String eventType, String payload) {
}
