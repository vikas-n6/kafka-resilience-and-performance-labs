package com.paymentlab.payment;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Module 6: idempotent persistence.
 *
 * The inbox registration and the business write run in ONE transaction:
 *   - register() returns 0  -> duplicate, nothing written, return false.
 *   - register() returns 1  -> first time, do the business write, return true.
 *
 * Because both statements share the transaction, there is no window where an
 * event is marked processed but its business row is missing (or vice versa).
 * A crash before commit rolls back both; the redelivered copy is processed once.
 */
@Service
public class PaymentPersistenceService {

    private final InboxDao inbox;
    private final PaymentEventDao paymentEventDao;

    public PaymentPersistenceService(InboxDao inbox, PaymentEventDao paymentEventDao) {
        this.inbox = inbox;
        this.paymentEventDao = paymentEventDao;
    }

    /** @return true if processed now, false if it was a duplicate (skipped). */
    @Transactional
    public boolean persistIdempotent(PaymentEvent event, Integer riskScore, int partition, long offset) {
        if (inbox.register(event.eventId()) == 0) {
            return false; // already processed — idempotent skip
        }
        paymentEventDao.insert(event, riskScore, partition, offset);
        return true;
    }
}
