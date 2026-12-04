package com.paymentlab.gateway;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * Module 8: synchronous vs asynchronous payment flows.
 *
 * SYNC  - insert PENDING, call the gateway, get the outcome in-line, update to
 *         SUCCEEDED/FAILED. One request, final answer on return.
 * ASYNC - insert PENDING and return (the controller answers 202). The outcome
 *         arrives LATER via the webhook. 202 means "accepted", NOT "succeeded".
 *
 * handleCallback uses a CONDITIONAL update (only PENDING -> X), so a duplicate
 * callback updates zero rows and is counted, not applied twice.
 */
@Service
public class GatewayService {

    private final PaymentDao dao;
    private final SimulatedGateway gateway;
    private final Counter duplicateCallbacks;

    public GatewayService(PaymentDao dao, SimulatedGateway gateway, MeterRegistry registry) {
        this.dao = dao;
        this.gateway = gateway;
        this.duplicateCallbacks = registry.counter("gateway.callback.duplicates");
    }

    @Transactional
    public Payment chargeSync(BigDecimal amount, String currency, String desired) {
        String paymentId = "pay_" + UUID.randomUUID().toString().substring(0, 8);
        String idemKey = "idem_" + UUID.randomUUID();
        dao.insertPending(paymentId, idemKey, amount, currency);
        GatewayOutcome outcome = gateway.chargeSync(idemKey, desired);
        dao.conditionalUpdateStatus(paymentId, "PENDING",
                outcome == GatewayOutcome.SUCCEEDED ? "SUCCEEDED" : "FAILED",
                "gw_sync_" + UUID.randomUUID().toString().substring(0, 8));
        return dao.find(paymentId);
    }

    public Payment chargeAsync(BigDecimal amount, String currency, String desired, boolean suppressCallback) {
        String paymentId = "pay_" + UUID.randomUUID().toString().substring(0, 8);
        String idemKey = "idem_" + UUID.randomUUID();
        dao.insertPending(paymentId, idemKey, amount, currency); // persisted as PENDING
        gateway.chargeAsync(idemKey, paymentId, desired, suppressCallback);
        return dao.find(paymentId); // still PENDING — the caller must not treat this as success
    }

    public boolean handleCallback(CallbackPayload payload) {
        String newStatus = GatewayOutcome.valueOf(payload.outcome()) == GatewayOutcome.SUCCEEDED
                ? "SUCCEEDED" : "FAILED";
        int updated = dao.conditionalUpdateStatus(payload.paymentId(), "PENDING", newStatus, payload.gatewayRef());
        if (updated == 0) {
            duplicateCallbacks.increment(); // already resolved -> duplicate/late callback
        }
        return updated == 1;
    }
}
