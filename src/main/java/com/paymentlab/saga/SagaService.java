package com.paymentlab.saga;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.paymentlab.gateway.Payment;
import com.paymentlab.gateway.PaymentDao;
import com.paymentlab.gateway.SimulatedGateway;
import com.paymentlab.outbox.OutboxDao;
import com.paymentlab.payment.InboxDao;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * Module 10: outbox write + saga orchestration.
 *
 * checkout(): charges the payment AND writes the PaymentCompleted outbox event in
 * ONE transaction — there is no way to end up "paid but no event" or "event but
 * not paid".
 *
 * handlePaymentCompleted(): the saga step. Idempotent (inbox), then tries to
 * reserve inventory. If inventory FAILS, it does not delete or ignore the event —
 * the money really moved — it runs a business COMPENSATION: initiate a refund.
 */
@Service
public class SagaService {

    private static final Logger log = LoggerFactory.getLogger(SagaService.class);

    private final PaymentDao paymentDao;
    private final SimulatedGateway gateway;
    private final OutboxDao outboxDao;
    private final InboxDao inbox;
    private final InventoryDao inventoryDao;
    private final ObjectMapper mapper;

    private final Counter reserved;
    private final Counter compensations;
    private final Counter duplicates;

    public SagaService(PaymentDao paymentDao, SimulatedGateway gateway, OutboxDao outboxDao,
                       InboxDao inbox, InventoryDao inventoryDao, ObjectMapper mapper,
                       MeterRegistry registry) {
        this.paymentDao = paymentDao;
        this.gateway = gateway;
        this.outboxDao = outboxDao;
        this.inbox = inbox;
        this.inventoryDao = inventoryDao;
        this.mapper = mapper;
        this.reserved = registry.counter("saga.inventory.reserved");
        this.compensations = registry.counter("saga.compensation.refund");
        this.duplicates = registry.counter("saga.duplicates");
    }

    @Transactional
    public Payment checkout(String sku, int qty, BigDecimal amount) {
        String paymentId = "pay_" + UUID.randomUUID().toString().substring(0, 8);
        String idemKey = "idem_" + UUID.randomUUID();
        paymentDao.insertPending(paymentId, idemKey, amount, "USD");
        gateway.chargeSync(idemKey, "succeed");
        paymentDao.conditionalUpdateStatus(paymentId, "PENDING", "SUCCEEDED", "gw_saga");

        // SAME transaction as the payment update:
        try {
            String payload = mapper.writeValueAsString(
                    new SagaEventPayload(UUID.randomUUID().toString(), paymentId, sku, qty));
            outboxDao.insert(paymentId, "PaymentCompleted", payload);
        } catch (Exception e) {
            throw new RuntimeException("cannot serialize saga event", e);
        }
        return paymentDao.find(paymentId);
    }

    @Transactional
    public void handlePaymentCompleted(SagaEventPayload e) {
        if (inbox.register(UUID.fromString(e.eventId())) == 0) {
            duplicates.increment(); // duplicate outbox publication — already handled
            return;
        }
        int reservedRows = inventoryDao.reserve(e.sku(), e.qty());
        if (reservedRows == 1) {
            reserved.increment();
            log.info("saga: reserved {} x{} for payment {}", e.sku(), e.qty(), e.paymentId());
        } else {
            // Inventory failed AFTER the payment succeeded. Compensate — do NOT
            // just drop the event; the customer was charged, so we refund.
            paymentDao.conditionalUpdateStatus(e.paymentId(), "SUCCEEDED", "REFUND_INITIATED", "saga_refund");
            compensations.increment();
            log.warn("saga: inventory insufficient for {} x{} -> COMPENSATION: refund initiated for payment {}",
                    e.sku(), e.qty(), e.paymentId());
        }
    }
}
