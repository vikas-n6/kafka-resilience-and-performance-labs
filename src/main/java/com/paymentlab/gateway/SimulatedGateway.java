package com.paymentlab.gateway;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Module 8/9: a stand-in payment gateway.
 *
 * It keeps a LEDGER keyed by the stable idempotency_key — this is what makes
 * reconciliation possible: even if our callback is lost, the gateway still knows
 * the real outcome and getStatus() can return it. chargeAsync optionally
 * suppresses the callback to simulate "the gateway processed it but the webhook
 * never arrived" (the uncertain-outcome case for Module 9).
 */
@Component
public class SimulatedGateway {

    private static final Logger log = LoggerFactory.getLogger(SimulatedGateway.class);

    private final ConcurrentHashMap<String, GatewayOutcome> ledger = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler =
            Executors.newScheduledThreadPool(2, r -> {
                Thread t = new Thread(r, "gateway-callback");
                t.setDaemon(true);
                return t;
            });

    private final WebhookSigner signer;
    private final ObjectMapper mapper;
    private final long callbackDelayMs;
    private final String callbackUrl;

    public SimulatedGateway(WebhookSigner signer, ObjectMapper mapper,
                            @Value("${app.gateway.callback-delay-ms:300}") long callbackDelayMs,
                            @Value("${app.gateway.callback-url:http://localhost:8080/api/gateway/callback}") String callbackUrl) {
        this.signer = signer;
        this.mapper = mapper;
        this.callbackDelayMs = callbackDelayMs;
        this.callbackUrl = callbackUrl;
    }

    private GatewayOutcome decide(String desired) {
        return "fail".equalsIgnoreCase(desired) ? GatewayOutcome.FAILED : GatewayOutcome.SUCCEEDED;
    }

    /** Synchronous charge: the outcome is known when the call returns. */
    public GatewayOutcome chargeSync(String idempotencyKey, String desired) {
        GatewayOutcome outcome = decide(desired);
        ledger.put(idempotencyKey, outcome);
        return outcome;
    }

    /** Async charge: returns a gatewayRef immediately (HTTP 202 semantics); the
     *  real outcome arrives later via the callback (unless suppressed). */
    public String chargeAsync(String idempotencyKey, String paymentId, String desired, boolean suppressCallback) {
        GatewayOutcome outcome = decide(desired);
        ledger.put(idempotencyKey, outcome);
        String gatewayRef = "gw_" + UUID.randomUUID().toString().substring(0, 12);
        if (!suppressCallback) {
            scheduler.schedule(() -> sendCallback(paymentId, idempotencyKey, outcome, gatewayRef),
                    callbackDelayMs, TimeUnit.MILLISECONDS);
        } else {
            log.warn("gateway: callback SUPPRESSED for paymentId={} (simulating lost webhook)", paymentId);
        }
        return gatewayRef;
    }

    /** Reconciliation lookup by the stable key. */
    public GatewayOutcome getStatus(String idempotencyKey) {
        return ledger.getOrDefault(idempotencyKey, GatewayOutcome.UNKNOWN);
    }

    private void sendCallback(String paymentId, String idempotencyKey, GatewayOutcome outcome, String gatewayRef) {
        try {
            String body = mapper.writeValueAsString(
                    new CallbackPayload(paymentId, idempotencyKey, outcome.name(), gatewayRef));
            String signature = signer.sign(body);
            RestClient.create().post()
                    .uri(callbackUrl)
                    .header("X-Signature", signature)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(body)
                    .retrieve()
                    .toBodilessEntity();
        } catch (Exception e) {
            log.error("gateway: callback delivery failed for paymentId={}", paymentId, e);
        }
    }
}
