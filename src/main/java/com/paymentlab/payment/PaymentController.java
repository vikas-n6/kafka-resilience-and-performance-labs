package com.paymentlab.payment;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

/**
 * Entry point to "initiate" a payment. For Module 1 this just builds an event
 * and publishes it to Kafka. The HTTP layer does NOT wait for the consumer.
 *
 * We return 202 Accepted on purpose: it means "we accepted your request for
 * asynchronous processing", NOT "the payment succeeded". Treating 202 as
 * success is a classic bug we'll study properly in Module 8.
 */
@RestController
@RequestMapping("/api/payments")
public class PaymentController {

    private final PaymentEventProducer producer;
    private final PaymentEventDao dao;

    public PaymentController(PaymentEventProducer producer, PaymentEventDao dao) {
        this.producer = producer;
        this.dao = dao;
    }

    public record InitiatePaymentRequest(BigDecimal amount, String currency) {}

    @PostMapping
    public ResponseEntity<Map<String, Object>> initiate(@RequestBody InitiatePaymentRequest req) {
        String paymentId = "pay_" + UUID.randomUUID().toString().substring(0, 8);
        // Module 3: pick from a small HOT set of merchants so the Caffeine cache
        // has a high hit rate while the merchants table itself is large (500k).
        String merchantCode = "M" + String.format("%07d",
                java.util.concurrent.ThreadLocalRandom.current().nextInt(1, 11));
        PaymentEvent event = new PaymentEvent(
                UUID.randomUUID(),
                paymentId,
                merchantCode,
                req.amount(),
                req.currency() == null ? "USD" : req.currency(),
                "INITIATED",
                Instant.now()
        );
        producer.publish(event);

        return ResponseEntity.accepted().body(Map.of(
                "paymentId", paymentId,
                "eventId", event.eventId().toString(),
                "status", "INITIATED",
                "note", "202 = accepted for async processing, NOT payment success"
        ));
    }

    /** Quick way to confirm the consumer persisted events. */
    @GetMapping("/count")
    public ResponseEntity<Map<String, Object>> count() {
        return ResponseEntity.status(HttpStatus.OK)
                .body(Map.of("persistedEvents", dao.count()));
    }
}
