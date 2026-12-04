package com.paymentlab.gateway;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;

/**
 * Module 8: callback authentication. The gateway signs the raw callback body
 * with a shared secret (HMAC-SHA256); our webhook recomputes and compares in
 * constant time. An unsigned or wrongly-signed callback is rejected — otherwise
 * anyone who learns the URL could mark payments SUCCEEDED.
 */
@Component
public class WebhookSigner {

    private final byte[] secret;

    public WebhookSigner(@Value("${app.gateway.webhook-secret:change-me-in-prod}") String secret) {
        this.secret = secret.getBytes(StandardCharsets.UTF_8);
    }

    public String sign(String body) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret, "HmacSHA256"));
            return HexFormat.of().formatHex(mac.doFinal(body.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new IllegalStateException("cannot sign", e);
        }
    }

    public boolean verify(String body, String providedSignature) {
        if (providedSignature == null) {
            return false;
        }
        byte[] expected = sign(body).getBytes(StandardCharsets.UTF_8);
        byte[] provided = providedSignature.getBytes(StandardCharsets.UTF_8);
        return MessageDigest.isEqual(expected, provided); // constant-time
    }
}
