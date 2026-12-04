package com.paymentlab.gateway;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.Map;

/**
 * Module 8 endpoints. The /callback webhook authenticates the HMAC signature
 * over the RAW body before trusting anything in it.
 */
@RestController
@RequestMapping("/api/gateway")
public class GatewayController {

    private final GatewayService service;
    private final WebhookSigner signer;
    private final ObjectMapper mapper;
    private final PaymentDao dao;

    public GatewayController(GatewayService service, WebhookSigner signer, ObjectMapper mapper, PaymentDao dao) {
        this.service = service;
        this.signer = signer;
        this.mapper = mapper;
        this.dao = dao;
    }

    @PostMapping("/sync-charge")
    public Payment syncCharge(@RequestParam BigDecimal amount,
                              @RequestParam(defaultValue = "USD") String currency,
                              @RequestParam(defaultValue = "succeed") String outcome) {
        return service.chargeSync(amount, currency, outcome);
    }

    @PostMapping("/async-charge")
    public ResponseEntity<Payment> asyncCharge(@RequestParam BigDecimal amount,
                                               @RequestParam(defaultValue = "USD") String currency,
                                               @RequestParam(defaultValue = "succeed") String outcome,
                                               @RequestParam(defaultValue = "false") boolean suppressCallback) {
        Payment p = service.chargeAsync(amount, currency, outcome, suppressCallback);
        return ResponseEntity.accepted().body(p); // 202 Accepted, status still PENDING
    }

    @PostMapping("/callback")
    public ResponseEntity<Map<String, Object>> callback(
            @RequestBody String rawBody,
            @RequestHeader(value = "X-Signature", required = false) String signature) {
        if (!signer.verify(rawBody, signature)) {
            return ResponseEntity.status(401).body(Map.of("error", "invalid signature"));
        }
        try {
            CallbackPayload payload = mapper.readValue(rawBody, CallbackPayload.class);
            boolean applied = service.handleCallback(payload);
            return ResponseEntity.ok(Map.of("applied", applied)); // applied=false -> duplicate/late
        } catch (Exception e) {
            return ResponseEntity.badRequest().body(Map.of("error", "bad payload: " + e.getMessage()));
        }
    }

    @GetMapping("/payment/{id}")
    public Payment get(@PathVariable String id) {
        return dao.find(id);
    }
}
