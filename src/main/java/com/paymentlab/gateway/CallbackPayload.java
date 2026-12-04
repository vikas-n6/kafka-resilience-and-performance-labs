package com.paymentlab.gateway;

/** The webhook body the gateway POSTs back for an async charge. */
public record CallbackPayload(
        String paymentId,
        String idempotencyKey,
        String outcome,     // GatewayOutcome name
        String gatewayRef) {
}
