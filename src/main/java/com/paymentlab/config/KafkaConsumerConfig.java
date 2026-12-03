package com.paymentlab.config;

import com.paymentlab.payment.PaymentEvent;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties.AckMode;

/**
 * MODULE 2 — consumer configuration & concurrency.
 *
 * We stop relying on Spring Boot's default listener container factory and build
 * our own so the two most important behaviours are explicit in code:
 *
 *   1. CONCURRENCY. setConcurrency(n) starts n listener threads, each with its
 *      OWN KafkaConsumer. Kafka's group coordinator then assigns partitions
 *      across those consumers. So concurrency is bounded by partition count:
 *      with 3 partitions, concurrency=3 gives one thread per partition;
 *      concurrency=6 would leave 3 threads idle. This is parallelism ACROSS
 *      partitions — within a single partition processing stays sequential,
 *      which is exactly what preserves per-paymentId ordering.
 *
 *   2. ACK MODE = MANUAL. The listener must call Acknowledgment.acknowledge()
 *      itself. Spring then commits that offset on the next poll. If the method
 *      returns WITHOUT acking (e.g. it threw), the offset is not committed and
 *      the record is redelivered. This makes the at-least-once contract
 *      explicit and hands us the lever we need for idempotency (Module 6) and
 *      pause/resume backpressure (Module 4).
 *
 * The per-consumer tuning knobs (max.poll.records, max.poll.interval.ms,
 * session.timeout.ms, heartbeat.interval.ms, enable.auto.commit=false) live in
 * application.yml under spring.kafka.consumer.* and are applied by the
 * Boot-provided ConsumerFactory that we inject here.
 *
 * WHAT SPRING DOES vs WHAT WE DO:
 *   - Spring provides: the ConsumerFactory, the container threading model, the
 *     heartbeat thread, offset-commit plumbing, rebalance handling.
 *   - We decide: how many threads, when an offset is considered processed
 *     (manual ack), and (later) error handling and pause/resume policy.
 */
@Configuration
public class KafkaConsumerConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, PaymentEvent> paymentKafkaListenerContainerFactory(
            ConsumerFactory<String, PaymentEvent> consumerFactory,
            @Value("${app.kafka.consumer-concurrency:3}") int concurrency) {

        var factory = new ConcurrentKafkaListenerContainerFactory<String, PaymentEvent>();
        factory.setConsumerFactory(consumerFactory);

        // One listener thread per partition (see class javadoc).
        factory.setConcurrency(concurrency);

        // The listener owns the commit: offset advances only after acknowledge().
        factory.getContainerProperties().setAckMode(AckMode.MANUAL);

        return factory;
    }
}
