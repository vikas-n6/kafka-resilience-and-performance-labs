package com.paymentlab.gateway;

import java.math.BigDecimal;

/** The payment aggregate (payments table). */
public record Payment(
        String paymentId,
        String idempotencyKey,
        BigDecimal amount,
        String currency,
        String status,
        String gatewayRef,
        int version) {
}
