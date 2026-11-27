package com.example.canteen.order.events;

import java.math.BigDecimal;
import java.time.Instant;

/** Consumed: payment-service approved the payment. Routing key {@code payment.approved}. */
public record PaymentApproved(
        String eventId,
        String eventType,
        Instant occurredAt,
        String orderId,
        BigDecimal amount) {
}
