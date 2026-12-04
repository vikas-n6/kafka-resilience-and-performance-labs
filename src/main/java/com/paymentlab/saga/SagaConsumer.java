package com.paymentlab.saga;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Module 10: consumes PaymentCompleted events published from the outbox and
 * drives the saga. Uses the String-based sagaListenerContainerFactory.
 */
@Component
public class SagaConsumer {

    private static final Logger log = LoggerFactory.getLogger(SagaConsumer.class);

    private final SagaService sagaService;
    private final ObjectMapper mapper;

    public SagaConsumer(SagaService sagaService, ObjectMapper mapper) {
        this.sagaService = sagaService;
        this.mapper = mapper;
    }

    @KafkaListener(topics = "${app.saga.topic:saga.payment-completed}",
            containerFactory = "sagaListenerContainerFactory")
    public void onPaymentCompleted(String payload) {
        try {
            SagaEventPayload event = mapper.readValue(payload, SagaEventPayload.class);
            sagaService.handlePaymentCompleted(event);
        } catch (Exception e) {
            // Not acked (RECORD mode) -> redelivered. Idempotency makes retry safe.
            log.error("saga: failed to handle payload={}", payload, e);
            throw new RuntimeException(e);
        }
    }
}
