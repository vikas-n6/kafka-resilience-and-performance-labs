package com.paymentlab.outbox;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Module 10: ships outbox rows to Kafka.
 *
 * Leases unpublished rows (SKIP LOCKED), publishes each, marks it published —
 * all in one transaction. The Kafka send and the DB commit are NOT one atomic
 * unit (no Kafka tx here): if we crash after publishing but before commit, the
 * row stays unpublished and is published AGAIN next tick. That is the expected
 * at-least-once behaviour of the outbox — duplicates are fine because the
 * consumer (SagaService) is idempotent.
 */
@Component
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final OutboxDao outboxDao;
    private final KafkaTemplate<String, String> sagaKafkaTemplate;
    private final String topic;
    private final Counter published;

    public OutboxPublisher(OutboxDao outboxDao,
                           KafkaTemplate<String, String> sagaKafkaTemplate,
                           MeterRegistry registry,
                           @Value("${app.saga.topic:saga.payment-completed}") String topic) {
        this.outboxDao = outboxDao;
        this.sagaKafkaTemplate = sagaKafkaTemplate;
        this.topic = topic;
        this.published = registry.counter("outbox.published");
    }

    @Scheduled(fixedDelayString = "${app.outbox.interval-ms:1000}")
    @Transactional
    public void publishBatch() {
        var batch = outboxDao.leaseUnpublished(50);
        for (OutboxEvent ev : batch) {
            try {
                sagaKafkaTemplate.send(topic, ev.aggregateId(), ev.payload()).get(); // block until acked
                outboxDao.markPublished(ev.id());
                published.increment();
            } catch (Exception e) {
                // leave it unpublished; next tick retries. Stop this batch so we
                // don't commit markPublished for rows we didn't actually send.
                log.error("outbox publish failed for id={}, will retry", ev.id(), e);
                throw new RuntimeException(e); // roll back the whole batch tx
            }
        }
    }
}
