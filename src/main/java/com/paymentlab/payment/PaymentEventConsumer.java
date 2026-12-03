package com.paymentlab.payment;

import com.paymentlab.merchant.MerchantRiskService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;

/**
 * Reads PaymentEvents and persists them. Module 5 adds three processing modes to
 * contrast SAFE vs UNSAFE offset handling when offloading to a thread pool:
 *
 *   SYNC          - process on the listener thread, then ack. (Modules 2-4.)
 *   ASYNC_UNSAFE  - ack IMMEDIATELY, then hand the record to the executor.
 *                   THE BUG: the offset is committed before the work runs, so if
 *                   the pool REJECTS the task (queue full) or the app dies before
 *                   the task finishes, the event is gone forever — the offset
 *                   already moved past it. Handing a record to an in-memory
 *                   executor is NOT the same as processing it.
 *   ASYNC_SAFE    - submit to the executor but ack ONLY after the task completes;
 *                   on rejection, run the task on the listener thread
 *                   (caller-runs). Nothing is lost, but note you no longer get
 *                   "free" parallelism — correctness costs you the backpressure.
 *
 * AT-LEAST-ONCE still holds in SYNC/ASYNC_SAFE (ack after success). ASYNC_UNSAFE
 * degrades to at-most-once / lossy, which is the whole point of the demo.
 */
@Component
public class PaymentEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(PaymentEventConsumer.class);

    public enum Mode { SYNC, ASYNC_UNSAFE, ASYNC_SAFE }

    private final PaymentPersistenceService persistence;
    private final MerchantRiskService riskService;
    private final com.paymentlab.resilience.PaymentValidator validator;
    private final ThreadPoolExecutor executor;
    private final Mode mode;
    private final long processingDelayMs;

    private final Counter processed;
    private final Counter duplicates;
    private final Counter rejected;
    private final Counter lost;

    public PaymentEventConsumer(PaymentPersistenceService persistence,
                                MerchantRiskService riskService,
                                com.paymentlab.resilience.PaymentValidator validator,
                                ThreadPoolExecutor paymentProcessingExecutor,
                                MeterRegistry registry,
                                @Value("${app.processing.mode:sync}") String mode,
                                @Value("${app.processing.delay-ms:0}") long processingDelayMs) {
        this.persistence = persistence;
        this.riskService = riskService;
        this.validator = validator;
        this.executor = paymentProcessingExecutor;
        this.mode = Mode.valueOf(mode.trim().toUpperCase().replace('-', '_'));
        this.processingDelayMs = processingDelayMs;
        this.processed = registry.counter("payment.events.processed");
        this.duplicates = registry.counter("payment.events.duplicates");
        this.rejected = registry.counter("payment.processing.rejected");
        this.lost = registry.counter("payment.processing.lost");
        log.info("PaymentEventConsumer mode={} delayMs={}", this.mode, processingDelayMs);
    }

    @KafkaListener(
            topics = "${app.kafka.payments-topic}",
            containerFactory = "paymentKafkaListenerContainerFactory")
    public void onPaymentEvent(ConsumerRecord<String, PaymentEvent> record, Acknowledgment ack) {
        switch (mode) {
            case SYNC -> {
                process(record);
                ack.acknowledge();
            }
            case ASYNC_UNSAFE -> {
                // BUG ON PURPOSE: commit the offset before the work is done.
                ack.acknowledge();
                try {
                    executor.execute(() -> process(record));
                } catch (RejectedExecutionException e) {
                    rejected.increment();
                    lost.increment(); // acked already -> this event is lost
                    log.warn("LOST (unsafe): paymentId={} offset={} rejected after ack",
                            record.value().paymentId(), record.offset());
                }
            }
            case ASYNC_SAFE -> {
                try {
                    Future<?> f = executor.submit(() -> process(record));
                    f.get(); // wait for completion before acking
                } catch (RejectedExecutionException e) {
                    rejected.increment();
                    process(record); // caller-runs fallback: no loss
                } catch (Exception e) {
                    // do NOT ack -> record is redelivered (at-least-once preserved)
                    log.error("processing failed, not acking offset={}", record.offset(), e);
                    return;
                }
                ack.acknowledge(); // only after the work actually completed
            }
        }
    }

    private void process(ConsumerRecord<String, PaymentEvent> record) {
        PaymentEvent event = record.value();
        if (processingDelayMs > 0) {
            try {
                Thread.sleep(processingDelayMs); // simulate slow work to saturate the pool
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                return;
            }
        }
        // Module 7: business validation. May throw Transient/Permanent exceptions,
        // which propagate to the listener and are handled by the DefaultErrorHandler
        // (retry+backoff, or straight-to-DLT for permanent). Only reached in SYNC
        // mode — in async modes the throw happens off the listener thread.
        validator.validate(event);

        int riskScore = riskService.getRiskScore(event.merchantCode());
        // Module 6: register + business write in one transaction; replay is a no-op.
        boolean wasNew = persistence.persistIdempotent(
                event, riskScore, record.partition(), record.offset());
        if (wasNew) {
            processed.increment();
        } else {
            duplicates.increment();
            log.info("DUPLICATE skipped eventId={} paymentId={}", event.eventId(), event.paymentId());
        }
    }
}
