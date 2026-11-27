package com.example.canteen.payment.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Published when the payment went through. Routing key {@code payment.approved}. */
public record PaymentApproved(
        String eventId,
        String eventType,
        Instant occurredAt,
        String orderId,
        BigDecimal amount) {

    public static final String TYPE = "PaymentApproved";

    public static PaymentApproved of(String orderId, BigDecimal amount) {
        return new PaymentApproved(UUID.randomUUID().toString(), TYPE, Instant.now(), orderId, amount);
    }
}
