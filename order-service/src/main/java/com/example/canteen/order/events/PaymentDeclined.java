package com.example.canteen.order.events;

import java.math.BigDecimal;
import java.time.Instant;

/** Consumed: payment-service declined the payment. Routing key {@code payment.declined}. */
public record PaymentDeclined(
        String eventId,
        String eventType,
        Instant occurredAt,
        String orderId,
        BigDecimal amount,
        String reason) {
}
