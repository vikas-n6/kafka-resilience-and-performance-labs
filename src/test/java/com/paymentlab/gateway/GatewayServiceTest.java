package com.paymentlab.gateway;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class GatewayServiceTest {

    private final PaymentDao dao = Mockito.mock(PaymentDao.class);
    private final SimulatedGateway gateway = Mockito.mock(SimulatedGateway.class);
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final GatewayService service = new GatewayService(dao, gateway, registry);

    @Test
    void firstCallbackApplied() {
        when(dao.conditionalUpdateStatus("pay_1", "PENDING", "SUCCEEDED", "gw_1")).thenReturn(1);
        boolean applied = service.handleCallback(new CallbackPayload("pay_1", "k", "SUCCEEDED", "gw_1"));
        assertTrue(applied);
        assertEquals(0.0, registry.counter("gateway.callback.duplicates").count());
    }

    @Test
    void duplicateCallbackNotApplied() {
        when(dao.conditionalUpdateStatus(eq("pay_1"), eq("PENDING"), anyString(), any())).thenReturn(0);
        boolean applied = service.handleCallback(new CallbackPayload("pay_1", "k", "SUCCEEDED", "gw_1"));
        assertFalse(applied);
        assertEquals(1.0, registry.counter("gateway.callback.duplicates").count());
    }

    @Test
    void failedOutcomeMapsToFailedStatus() {
        service.handleCallback(new CallbackPayload("pay_2", "k", "FAILED", "gw_2"));
        verify(dao).conditionalUpdateStatus("pay_2", "PENDING", "FAILED", "gw_2");
    }
}
