package com.example.canteen.payment.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Our reply to a ChargePayment (mediator topology). It goes to the address the mediator put in the
 * request's reply_to property, not to canteen.events: in the mediator topology only the mediator
 * needs to know, and the mediator decides what happens next.
 */
public record PaymentResult(
        String eventId,
        String eventType,
        Instant occurredAt,
        String orderId,
        boolean approved,
        BigDecimal amount,
        String reason) {

    public static final String TYPE = "PaymentResult";

    public static PaymentResult approved(String orderId, BigDecimal amount) {
        return new PaymentResult(UUID.randomUUID().toString(), TYPE, Instant.now(), orderId, true, amount, null);
    }

    public static PaymentResult declined(String orderId, BigDecimal amount, String reason) {
        return new PaymentResult(UUID.randomUUID().toString(), TYPE, Instant.now(), orderId, false, amount, reason);
    }
}
