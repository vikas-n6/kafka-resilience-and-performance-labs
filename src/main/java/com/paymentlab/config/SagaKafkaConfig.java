package com.paymentlab.config;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import com.paymentlab.payment.PaymentEvent;
import org.springframework.boot.autoconfigure.kafka.KafkaConnectionDetails;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.ContainerProperties.AckMode;

import java.util.HashMap;
import java.util.Map;

/**
 * Module 10: a String-based producer/consumer pair for the saga topic. The
 * outbox payload is already a JSON String, so we ship it verbatim rather than
 * routing it through the PaymentEvent JsonDeserializer used by the main flow.
 */
@Configuration
public class SagaKafkaConfig {

    /**
     * Declaring the saga KafkaTemplate below suppresses Boot's auto-configured
     * default KafkaTemplate (@ConditionalOnMissingBean). Re-declare it here,
     * @Primary, built on the auto-configured ProducerFactory, for the main
     * PaymentEvent flow and the DLT recoverer.
     */
    @Bean
    @Primary
    public KafkaTemplate<String, PaymentEvent> kafkaTemplate(ProducerFactory<String, PaymentEvent> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    @Bean
    public KafkaTemplate<String, String> sagaKafkaTemplate(KafkaConnectionDetails kafka) {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, String.join(",", kafka.getBootstrapServers()));
        cfg.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        cfg.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        cfg.put(ProducerConfig.ACKS_CONFIG, "all");
        cfg.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(cfg));
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> sagaListenerContainerFactory(
            KafkaConnectionDetails kafka) {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, String.join(",", kafka.getBootstrapServers()));
        cfg.put(ConsumerConfig.GROUP_ID_CONFIG, "saga-service");
        cfg.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        cfg.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        cfg.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        var factory = new ConcurrentKafkaListenerContainerFactory<String, String>();
        factory.setConsumerFactory(new DefaultKafkaConsumerFactory<>(cfg));
        // RECORD ack mode: commit after each record returns normally (at-least-once).
        factory.getContainerProperties().setAckMode(AckMode.RECORD);
        return factory;
    }
}
