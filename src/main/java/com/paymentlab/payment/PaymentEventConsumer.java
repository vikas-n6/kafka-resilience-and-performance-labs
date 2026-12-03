package com.paymentlab.payment;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Reads PaymentEvents and persists them to PostgreSQL.
 *
 * DELIVERY SEMANTICS: AT-LEAST-ONCE, now with MANUAL acknowledgment (Module 2).
 * Kafka auto-commit is off; this method must call ack.acknowledge() to advance
 * the offset. So:
 *   - persist succeeds -> acknowledge() -> offset committed -> no redelivery.
 *   - persist throws / app crashes before acknowledge() -> offset NOT committed
 *     -> the SAME record is redelivered after restart/rebalance.
 * Duplicates are therefore still possible; we do NOT guard against them yet —
 * Module 6 (idempotency) is where we make the INSERT safe against replays.
 */
@Component
public class PaymentEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(PaymentEventConsumer.class);

    private final PaymentEventDao dao;
    private final com.paymentlab.merchant.MerchantRiskService riskService;

    public PaymentEventConsumer(PaymentEventDao dao,
                                com.paymentlab.merchant.MerchantRiskService riskService) {
        this.dao = dao;
        this.riskService = riskService;
    }

    @KafkaListener(
            topics = "${app.kafka.payments-topic}",
            containerFactory = "paymentKafkaListenerContainerFactory")
    public void onPaymentEvent(ConsumerRecord<String, PaymentEvent> record, Acknowledgment ack) {
        PaymentEvent event = record.value();
        // Thread name makes concurrency visible: each partition is handled by a
        // distinct consumer thread (e.g. ...-0-C-1, ...-1-C-1, ...-2-C-1).
        log.info("Consumed paymentId={} eventId={} status={} from partition={} offset={} on thread={}",
                event.paymentId(), event.eventId(), event.status(),
                record.partition(), record.offset(), Thread.currentThread().getName());

        // Module 3: repeated read (cached). This is the lookup we measure/optimize.
        int riskScore = riskService.getRiskScore(event.merchantCode());

        dao.insert(event, riskScore, record.partition(), record.offset());

        // MANUAL ack: commit the offset ONLY after the DB write succeeded. If
        // dao.insert() throws, we never reach this line, the offset is not
        // committed, and the record is redelivered -> at-least-once.
        ack.acknowledge();

        log.info("Persisted + acked paymentId={} eventId={}", event.paymentId(), event.eventId());
    }
}
