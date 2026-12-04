package com.paymentlab.saga;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.paymentlab.gateway.PaymentDao;
import com.paymentlab.gateway.SimulatedGateway;
import com.paymentlab.outbox.OutboxDao;
import com.paymentlab.payment.InboxDao;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class SagaServiceTest {

    private final PaymentDao paymentDao = Mockito.mock(PaymentDao.class);
    private final SimulatedGateway gateway = Mockito.mock(SimulatedGateway.class);
    private final OutboxDao outboxDao = Mockito.mock(OutboxDao.class);
    private final InboxDao inbox = Mockito.mock(InboxDao.class);
    private final InventoryDao inventoryDao = Mockito.mock(InventoryDao.class);
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final SagaService saga = new SagaService(
            paymentDao, gateway, outboxDao, inbox, inventoryDao, new ObjectMapper(), registry);

    private SagaEventPayload event(String sku, int qty) {
        return new SagaEventPayload(UUID.randomUUID().toString(), "pay_1", sku, qty);
    }

    @Test
    void duplicateEventIsSkipped() {
        when(inbox.register(any(UUID.class))).thenReturn(0); // already processed
        saga.handlePaymentCompleted(event("SKU-ABUNDANT", 1));
        verify(inventoryDao, never()).reserve(anyString(), anyInt());
        verify(paymentDao, never()).conditionalUpdateStatus(any(), any(), any(), any());
        assertEquals(1.0, registry.counter("saga.duplicates").count());
    }

    @Test
    void reservesWhenStockAvailable() {
        when(inbox.register(any(UUID.class))).thenReturn(1);
        when(inventoryDao.reserve("SKU-ABUNDANT", 2)).thenReturn(1); // reserved
        saga.handlePaymentCompleted(event("SKU-ABUNDANT", 2));
        verify(inventoryDao).reserve("SKU-ABUNDANT", 2);
        verify(paymentDao, never()).conditionalUpdateStatus(any(), eq("SUCCEEDED"), eq("REFUND_INITIATED"), any());
        assertEquals(1.0, registry.counter("saga.inventory.reserved").count());
    }

    @Test
    void compensatesWithRefundWhenStockInsufficient() {
        when(inbox.register(any(UUID.class))).thenReturn(1);
        when(inventoryDao.reserve("SKU-SCARCE", 5)).thenReturn(0); // insufficient
        var e = event("SKU-SCARCE", 5);
        saga.handlePaymentCompleted(e);
        verify(paymentDao).conditionalUpdateStatus(e.paymentId(), "SUCCEEDED", "REFUND_INITIATED", "saga_refund");
        assertEquals(1.0, registry.counter("saga.compensation.refund").count());
        assertEquals(0.0, registry.counter("saga.inventory.reserved").count());
    }
}
