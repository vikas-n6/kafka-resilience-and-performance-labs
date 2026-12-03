package com.paymentlab.backpressure;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Module 4: backpressure via listener container pause/resume.
 *
 * A scheduled control loop polls DbHealthProbe. When the DB is unhealthy it
 * PAUSES every listener container; when it recovers it RESUMES them.
 *
 * Key mechanics (and the things the brief warns not to assume):
 *  - pause() does NOT stop the consumer from calling poll(). The container keeps
 *    polling (so it keeps heartbeating and stays in the group — no rebalance),
 *    but poll() returns no new records. This is why backpressure here does not
 *    blow up an in-memory queue: un-consumed events stay in KAFKA, not in heap.
 *  - IN-FLIGHT records already returned by the last poll() before pause() are
 *    still delivered and processed; pause only blocks delivery of records
 *    fetched AFTER it takes effect.
 *  - This is COARSE, not a rate limiter. It is all-or-nothing (deliver vs stop),
 *    so it cannot hold throughput at exactly N/sec. A precise limiter needs a
 *    token bucket / Semaphore on top (noted for later).
 */
@Component
public class BackpressureManager {

    private static final Logger log = LoggerFactory.getLogger(BackpressureManager.class);

    private final KafkaListenerEndpointRegistry registry;
    private final DbHealthProbe health;
    private final Counter pauseEvents;
    private final Counter resumeEvents;

    private volatile boolean paused = false;

    public BackpressureManager(KafkaListenerEndpointRegistry registry,
                               DbHealthProbe health,
                               MeterRegistry meterRegistry) {
        this.registry = registry;
        this.health = health;
        this.pauseEvents = meterRegistry.counter("backpressure.pause.total");
        this.resumeEvents = meterRegistry.counter("backpressure.resume.total");
        // 1 = paused, 0 = running
        meterRegistry.gauge("backpressure.paused", this, b -> b.paused ? 1.0 : 0.0);
    }

    @Scheduled(fixedDelayString = "${app.backpressure.check-interval-ms:500}")
    public void control() {
        boolean healthy = health.isHealthy();
        if (!healthy && !paused) {
            pauseAll();
        } else if (healthy && paused) {
            resumeAll();
        }
    }

    private void pauseAll() {
        registry.getListenerContainers().forEach(MessageListenerContainer::pause);
        paused = true;
        pauseEvents.increment();
        log.warn("BACKPRESSURE: DB unhealthy -> PAUSED consumption (consumers keep polling, lag builds in Kafka)");
    }

    private void resumeAll() {
        registry.getListenerContainers().forEach(MessageListenerContainer::resume);
        paused = false;
        resumeEvents.increment();
        log.info("BACKPRESSURE: DB healthy -> RESUMED consumption (draining lag)");
    }

    public boolean isPaused() {
        return paused;
    }
}
