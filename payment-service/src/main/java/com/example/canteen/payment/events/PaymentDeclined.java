package com.example.canteen.payment.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Published when the payment was refused. Routing key {@code payment.declined}. */
public record PaymentDeclined(
        String eventId,
        String eventType,
        Instant occurredAt,
        String orderId,
        BigDecimal amount,
        String reason) {

    public static final String TYPE = "PaymentDeclined";

    public static PaymentDeclined of(String orderId, BigDecimal amount, String reason) {
        return new PaymentDeclined(UUID.randomUUID().toString(), TYPE, Instant.now(), orderId, amount, reason);
    }
}
