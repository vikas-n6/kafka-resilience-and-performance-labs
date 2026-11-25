package com.paymentlab.payment;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

/**
 * Publishes PaymentEvents to Kafka.
 *
 * KafkaTemplate is auto-configured by Spring Boot from the spring.kafka.producer
 * properties in application.yml (bootstrap servers, serializers, acks, idempotence).
 */
@Component
public class PaymentEventProducer {

    private static final Logger log = LoggerFactory.getLogger(PaymentEventProducer.class);

    private final KafkaTemplate<String, PaymentEvent> kafkaTemplate;
    private final String topic;

    public PaymentEventProducer(KafkaTemplate<String, PaymentEvent> kafkaTemplate,
                                @Value("${app.kafka.payments-topic}") String topic) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    public void publish(PaymentEvent event) {
        // KEY = paymentId. Kafka hashes the key to pick a partition, so all events
        // for the same payment land on the same partition -> processed in order.
        CompletableFuture<SendResult<String, PaymentEvent>> future =
                kafkaTemplate.send(topic, event.paymentId(), event);

        // send() is ASYNCHRONOUS and returns immediately. The callback runs when
        // the broker acknowledges. Logging the partition/offset here makes the
        // "where did it go" concrete.
        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to publish paymentId={} eventId={}",
                        event.paymentId(), event.eventId(), ex);
            } else {
                var md = result.getRecordMetadata();
                log.info("Published paymentId={} eventId={} -> topic={} partition={} offset={}",
                        event.paymentId(), event.eventId(), md.topic(), md.partition(), md.offset());
            }
        });
    }
}
