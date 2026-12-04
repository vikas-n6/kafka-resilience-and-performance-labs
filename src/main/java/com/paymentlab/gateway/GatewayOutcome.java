package com.paymentlab.gateway;

/** What the gateway says happened. UNKNOWN = we asked but it has no record. */
public enum GatewayOutcome {
    SUCCEEDED, FAILED, UNKNOWN
}
