package com.paymentlab.payment;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

/**
 * Module 7: monitors the Dead Letter Topic. In production this is where you
 * alert, inspect the failure headers (exception class/message/stacktrace that
 * the DeadLetterPublishingRecoverer adds), and decide whether to fix-and-replay
 * or discard. Here it just counts and logs.
 */
@Component
public class DltConsumer {

    private static final Logger log = LoggerFactory.getLogger(DltConsumer.class);

    private final Counter dltReceived;

    public DltConsumer(MeterRegistry registry) {
        this.dltReceived = registry.counter("payment.dlt.received");
    }

    @KafkaListener(topics = "${app.kafka.payments-topic}.DLT", groupId = "payment-dlt-monitor")
    public void onDeadLetter(
            ConsumerRecord<String, PaymentEvent> record,
            @Header(name = KafkaHeaders.DLT_EXCEPTION_FQCN, required = false) String exceptionClass,
            @Header(name = KafkaHeaders.DLT_EXCEPTION_MESSAGE, required = false) String exceptionMessage) {
        dltReceived.increment();
        var e = record.value();
        log.error("DLT received paymentId={} eventId={} cause={} msg={}",
                e == null ? "?" : e.paymentId(),
                e == null ? "?" : e.eventId(),
                exceptionClass, exceptionMessage);
    }
}
