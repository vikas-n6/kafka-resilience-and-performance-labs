package com.paymentlab.config;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.jvm.ExecutorServiceMetrics;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Module 5: a BOUNDED application thread pool for offloading record processing.
 *
 * Deliberately small (core=max=2, queue=5) so a burst overruns it and we can
 * observe the rejection policy fire. AbortPolicy throws
 * RejectedExecutionException when full — the consumer decides what that means:
 *   - async-unsafe: the record was already acked, so a rejection = LOST event.
 *   - async-safe:   the consumer runs the task itself (caller-runs) and only
 *                   acks after it completes, so a rejection loses nothing.
 *
 * Metrics (executor.*) are bound to Micrometer so pool size, active threads,
 * queue depth and completed tasks are visible via Actuator.
 */
@Configuration
public class AsyncProcessingConfig {

    @Bean(destroyMethod = "shutdown")
    public ThreadPoolExecutor paymentProcessingExecutor(
            MeterRegistry registry,
            @Value("${app.processing.pool.core:2}") int core,
            @Value("${app.processing.pool.max:2}") int max,
            @Value("${app.processing.pool.queue:5}") int queueCapacity) {

        var queue = new ArrayBlockingQueue<Runnable>(queueCapacity);
        var threadCount = new AtomicInteger();
        var executor = new ThreadPoolExecutor(
                core, max, 60, TimeUnit.SECONDS, queue,
                r -> {
                    Thread t = new Thread(r, "payment-proc-" + threadCount.incrementAndGet());
                    t.setDaemon(true);
                    return t;
                },
                new ThreadPoolExecutor.AbortPolicy());

        ExecutorServiceMetrics.monitor(registry, executor, "payment.processing");
        return executor;
    }
}
