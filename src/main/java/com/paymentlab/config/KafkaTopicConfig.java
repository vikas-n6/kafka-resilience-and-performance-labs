package com.paymentlab.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Declaring a NewTopic @Bean lets Spring Kafka's KafkaAdmin create the topic
 * on startup (if it does not already exist). This is a convenience for local
 * dev. In production, topics are usually created/managed by ops with explicit
 * replication and retention — we'll discuss that trade-off.
 *
 * partitions = unit of parallelism and ordering. Ordering is guaranteed only
 * WITHIN a partition, never across partitions. Remember this for Module 5.
 */
@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic paymentsTopic(
            @Value("${app.kafka.payments-topic}") String topic,
            @Value("${app.kafka.payments-partitions}") int partitions) {
        return TopicBuilder.name(topic)
                .partitions(partitions)
                .replicas(1) // single local broker
                .build();
    }
}
