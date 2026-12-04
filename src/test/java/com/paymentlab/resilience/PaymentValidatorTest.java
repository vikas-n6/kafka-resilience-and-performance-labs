package com.paymentlab.resilience;

import com.paymentlab.payment.PaymentEvent;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class PaymentValidatorTest {

    private PaymentEvent event(String merchantCode) {
        return new PaymentEvent(UUID.randomUUID(), "pay_1", merchantCode,
                new BigDecimal("10.00"), "USD", "INITIATED", Instant.now());
    }

    @Test
    void poisonIsPermanent() {
        var validator = new PaymentValidator(2);
        assertThrows(PermanentException.class, () -> validator.validate(event("POISON")));
    }

    @Test
    void flakyxIsAlwaysTransient() {
        var validator = new PaymentValidator(2);
        var e = event("FLAKYX");
        for (int i = 0; i < 5; i++) {
            assertThrows(TransientException.class, () -> validator.validate(e));
        }
    }

    @Test
    void flakyFailsThenRecovers() {
        var validator = new PaymentValidator(2); // fail twice, then pass
        var e = event("FLAKY");
        assertThrows(TransientException.class, () -> validator.validate(e)); // attempt 1
        assertThrows(TransientException.class, () -> validator.validate(e)); // attempt 2
        assertDoesNotThrow(() -> validator.validate(e));                     // attempt 3 recovers
    }

    @Test
    void flakyAttemptsAreTrackedPerEvent() {
        var validator = new PaymentValidator(1);
        var a = event("FLAKY");
        var b = event("FLAKY");
        assertThrows(TransientException.class, () -> validator.validate(a)); // a: attempt 1 fails
        assertThrows(TransientException.class, () -> validator.validate(b)); // b: attempt 1 fails (independent)
        assertDoesNotThrow(() -> validator.validate(a));                     // a: attempt 2 recovers
    }

    @Test
    void normalMerchantPasses() {
        var validator = new PaymentValidator(2);
        assertDoesNotThrow(() -> validator.validate(event("M0000001")));
    }
}
