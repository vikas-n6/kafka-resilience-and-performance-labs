package com.paymentlab.config;

import com.paymentlab.payment.PaymentEvent;
import com.paymentlab.resilience.PermanentException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties.AckMode;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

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
            DefaultErrorHandler kafkaErrorHandler,
            @Value("${app.kafka.consumer-concurrency:3}") int concurrency) {

        var factory = new ConcurrentKafkaListenerContainerFactory<String, PaymentEvent>();
        factory.setConsumerFactory(consumerFactory);

        // One listener thread per partition (see class javadoc).
        factory.setConcurrency(concurrency);

        // The listener owns the commit: offset advances only after acknowledge().
        factory.getContainerProperties().setAckMode(AckMode.MANUAL);

        // Module 7: retry-with-backoff, then dead-letter.
        factory.setCommonErrorHandler(kafkaErrorHandler);

        return factory;
    }

    /**
     * Module 7: on a listener exception, retry with exponential backoff; when
     * retries are exhausted, publish the record to <topic>.DLT. PermanentException
     * is classified as NON-retryable, so poison messages skip straight to the DLT
     * instead of wasting retries and blocking the partition.
     */
    @Bean
    public DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, PaymentEvent> template) {
        // Explicit destination: <topic>.DLT, same partition index (matches the
        // NewTopic we declare and the DltConsumer). The library default is
        // "<topic>-dlt", which would silently publish to a topic nobody reads.
        var recoverer = new DeadLetterPublishingRecoverer(template,
                (rec, ex) -> new org.apache.kafka.common.TopicPartition(
                        rec.topic() + ".DLT", rec.partition()));

        var backoff = new ExponentialBackOff(500L, 2.0);
        backoff.setMaxInterval(4000L);
        backoff.setMaxAttempts(4); // delivery attempts before the record is dead-lettered

        var handler = new DefaultErrorHandler(recoverer, backoff);
        handler.addNotRetryableExceptions(PermanentException.class);
        return handler;
    }
}
