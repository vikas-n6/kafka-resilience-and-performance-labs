package com.paymentlab.payment;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Reads PaymentEvents and persists them to PostgreSQL.
 *
 * DELIVERY SEMANTICS (Module 1 baseline): this is AT-LEAST-ONCE.
 * Spring Kafka disables Kafka's auto-commit and, by default, commits the
 * offset only AFTER this method returns normally. So:
 *   - process succeeds -> offset committed -> message not redelivered.
 *   - process throws / app crashes before commit -> offset NOT committed ->
 *     the SAME message is delivered again after restart/rebalance.
 * That means duplicates are possible. We do NOT guard against them yet —
 * Module 6 (idempotency) is where we make the INSERT safe against replays.
 */
@Component
public class PaymentEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(PaymentEventConsumer.class);

    private final PaymentEventDao dao;

    public PaymentEventConsumer(PaymentEventDao dao) {
        this.dao = dao;
    }

    @KafkaListener(topics = "${app.kafka.payments-topic}")
    public void onPaymentEvent(ConsumerRecord<String, PaymentEvent> record) {
        PaymentEvent event = record.value();
        log.info("Consumed paymentId={} eventId={} status={} from partition={} offset={}",
                event.paymentId(), event.eventId(), event.status(),
                record.partition(), record.offset());

        dao.insert(event, record.partition(), record.offset());

        log.info("Persisted paymentId={} eventId={}", event.paymentId(), event.eventId());
    }
}
