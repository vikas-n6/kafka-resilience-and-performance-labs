package com.paymentlab.lab;

import com.paymentlab.merchant.MerchantRiskDao;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Module 3 experiment driver. Not part of the payment flow; it exists to
 * generate measurable load for the DB-performance experiments.
 */
@RestController
@RequestMapping("/api/lab")
public class LabController {

    private static final Logger log = LoggerFactory.getLogger(LabController.class);

    private final PerfSandboxDao sandboxDao;
    private final MerchantRiskDao merchantRiskDao;
    private final com.paymentlab.backpressure.DbHealthProbe healthProbe;
    private final com.paymentlab.backpressure.BackpressureManager backpressure;
    private final com.paymentlab.payment.PaymentEventProducer producer;

    public LabController(PerfSandboxDao sandboxDao, MerchantRiskDao merchantRiskDao,
                         com.paymentlab.backpressure.DbHealthProbe healthProbe,
                         com.paymentlab.backpressure.BackpressureManager backpressure,
                         com.paymentlab.payment.PaymentEventProducer producer) {
        this.sandboxDao = sandboxDao;
        this.merchantRiskDao = merchantRiskDao;
        this.healthProbe = healthProbe;
        this.backpressure = backpressure;
        this.producer = producer;
    }

    /**
     * Module 6: publish the SAME event (identical eventId) `times` times to
     * simulate Kafka redelivery / duplicate production. The idempotent consumer
     * must persist it exactly once.
     */
    @PostMapping("/duplicate")
    public Map<String, Object> duplicate(@RequestParam(defaultValue = "5") int times) {
        java.util.UUID eventId = java.util.UUID.randomUUID();
        String paymentId = "dup_" + eventId.toString().substring(0, 8);
        var event = new com.paymentlab.payment.PaymentEvent(
                eventId, paymentId, "M0000001",
                new java.math.BigDecimal("7.77"), "USD", "INITIATED",
                java.time.Instant.now());
        for (int i = 0; i < times; i++) {
            producer.publish(event);
        }
        return Map.of("eventId", eventId.toString(), "paymentId", paymentId, "publishedTimes", times);
    }

    /** Module 4: simulate the DB going down/up to drive backpressure pause/resume. */
    @PostMapping("/db-health")
    public Map<String, Object> dbHealth(@RequestParam String state) {
        boolean down = "down".equalsIgnoreCase(state);
        healthProbe.setForcedDown(down);
        return Map.of("dbForcedDown", down);
    }

    /** Module 4: current backpressure state. */
    @GetMapping("/backpressure")
    public Map<String, Object> backpressureStatus() {
        return Map.of(
                "paused", backpressure.isPaused(),
                "dbForcedDown", healthProbe.isForcedDown(),
                "lastProbeMillis", healthProbe.getLastProbeMillis());
    }

    /** Insert `count` rows single-row vs batched; return the wall-clock for each. */
    @PostMapping("/seed-timing")
    public Map<String, Object> seedTiming(@RequestParam(defaultValue = "5000") int count) {
        List<String> payloads = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            payloads.add("payload-" + i + "-" + java.util.UUID.randomUUID());
        }

        sandboxDao.truncate();
        long t0 = System.nanoTime();
        sandboxDao.insertSingle(payloads);
        long singleMs = (System.nanoTime() - t0) / 1_000_000;

        sandboxDao.truncate();
        long t1 = System.nanoTime();
        sandboxDao.insertBatch(payloads);
        long batchMs = (System.nanoTime() - t1) / 1_000_000;

        return Map.of(
                "rows", count,
                "singleMs", singleMs,
                "batchMs", batchMs,
                "speedup", batchMs == 0 ? "n/a" : String.format("%.1fx", (double) singleMs / batchMs));
    }

    /**
     * Fire `threads` concurrent connection-hogging lookups, each holding its
     * connection for `holdSeconds`. With more threads than the Hikari pool size,
     * the extras block up to connection-timeout and then fail -> pool exhaustion.
     */
    @GetMapping("/exhaust")
    public Map<String, Object> exhaust(@RequestParam(defaultValue = "20") int threads,
                                       @RequestParam(defaultValue = "5") double holdSeconds) {
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        AtomicInteger ok = new AtomicInteger();
        AtomicInteger failed = new AtomicInteger();
        List<String> errors = new ArrayList<>();

        List<Callable<Void>> tasks = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            tasks.add(() -> {
                try {
                    merchantRiskDao.blockingLookup("M0000001", holdSeconds);
                    ok.incrementAndGet();
                } catch (Exception e) {
                    failed.incrementAndGet();
                    synchronized (errors) {
                        if (errors.size() < 3) errors.add(e.getClass().getSimpleName() + ": "
                                + (e.getMessage() == null ? "" : e.getMessage().split("\n")[0]));
                    }
                }
                return null;
            });
        }

        long t0 = System.nanoTime();
        try {
            pool.invokeAll(tasks);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            pool.shutdownNow();
        }
        long elapsedMs = (System.nanoTime() - t0) / 1_000_000;

        log.info("exhaust: threads={} hold={}s -> ok={} failed={} in {}ms",
                threads, holdSeconds, ok.get(), failed.get(), elapsedMs);

        return Map.of(
                "threads", threads,
                "holdSeconds", holdSeconds,
                "acquiredAndCompleted", ok.get(),
                "failedToAcquire", failed.get(),
                "elapsedMs", elapsedMs,
                "sampleErrors", errors);
    }
}
