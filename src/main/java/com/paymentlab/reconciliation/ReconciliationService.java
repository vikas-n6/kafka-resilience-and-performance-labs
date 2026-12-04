package com.paymentlab.reconciliation;

import com.paymentlab.gateway.GatewayOutcome;
import com.paymentlab.gateway.Payment;
import com.paymentlab.gateway.PaymentDao;
import com.paymentlab.gateway.SimulatedGateway;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

/**
 * Module 9: resolving UNCERTAIN payment outcomes.
 *
 * A payment can be left PENDING forever if its async callback is lost. This
 * worker finds stale PENDING rows and asks the gateway what actually happened,
 * using the payment's STABLE idempotency_key (never a new key — that would risk
 * a double charge). The rules the brief insists on:
 *   - UNKNOWN (gateway has no record) -> leave PENDING and retry later.
 *     NEVER mark it FAILED; "we don't know" is not "it failed".
 *   - SUCCEEDED/FAILED -> conditional transition from PENDING only.
 *
 * leaseStalePending uses SELECT ... FOR UPDATE SKIP LOCKED inside this
 * transaction, so running many instances/threads of this worker is safe: each
 * leases a disjoint set, none blocks on another, none double-processes a row.
 */
@Service
public class ReconciliationService {

    private static final Logger log = LoggerFactory.getLogger(ReconciliationService.class);

    private final PaymentDao dao;
    private final SimulatedGateway gateway;
    private final int scheduledStaleSeconds;

    public ReconciliationService(PaymentDao dao, SimulatedGateway gateway, MeterRegistry registry,
                                 @Value("${app.reconciliation.stale-seconds:30}") int scheduledStaleSeconds) {
        this.dao = dao;
        this.gateway = gateway;
        this.scheduledStaleSeconds = scheduledStaleSeconds;
    }

    @Transactional
    public ReconciliationResult reconcileOnce(int limit, int staleSeconds) {
        List<Payment> leased = dao.leaseStalePending(limit, staleSeconds);
        int succeeded = 0, failed = 0, unknown = 0;
        for (Payment p : leased) {
            GatewayOutcome outcome = gateway.getStatus(p.idempotencyKey()); // STABLE key
            switch (outcome) {
                case SUCCEEDED -> {
                    dao.conditionalUpdateStatus(p.paymentId(), "PENDING", "SUCCEEDED", "gw_reconciled");
                    succeeded++;
                }
                case FAILED -> {
                    dao.conditionalUpdateStatus(p.paymentId(), "PENDING", "FAILED", "gw_reconciled");
                    failed++;
                }
                case UNKNOWN -> unknown++; // leave PENDING; do NOT invent a failure
            }
        }
        return new ReconciliationResult(leased.size(), succeeded, failed, unknown);
    }

    @Scheduled(fixedDelayString = "${app.reconciliation.interval-ms:5000}")
    public void scheduledReconcile() {
        ReconciliationResult r = reconcileOnce(100, scheduledStaleSeconds);
        if (r.leased() > 0) {
            log.info("reconciliation: leased={} succeeded={} failed={} leftUnknown={}",
                    r.leased(), r.succeeded(), r.failed(), r.leftUnknown());
        }
    }
}
