package com.paymentlab.gateway;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class WebhookSignerTest {

    private final WebhookSigner signer = new WebhookSigner("test-secret");

    @Test
    void verifiesOwnSignature() {
        String body = "{\"paymentId\":\"pay_1\"}";
        assertTrue(signer.verify(body, signer.sign(body)));
    }

    @Test
    void rejectsWrongSignature() {
        assertFalse(signer.verify("{\"a\":1}", "deadbeef"));
    }

    @Test
    void rejectsNullSignature() {
        assertFalse(signer.verify("{\"a\":1}", null));
    }

    @Test
    void differentBodyProducesDifferentSignature() {
        assertNotEquals(signer.sign("{\"a\":1}"), signer.sign("{\"a\":2}"));
    }

    @Test
    void differentSecretRejects() {
        String body = "{\"a\":1}";
        String otherSig = new WebhookSigner("other-secret").sign(body);
        assertFalse(signer.verify(body, otherSig));
    }
}
