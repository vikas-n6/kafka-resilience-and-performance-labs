package com.paymentlab.reconciliation;

/** Outcome of one reconciliation pass. */
public record ReconciliationResult(int leased, int succeeded, int failed, int leftUnknown) {
}
