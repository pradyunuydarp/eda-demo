package com.example.canteen.kitchen.events;

import java.time.Instant;

/**
 * Consumed: the order is paid, so start cooking. Routing key {@code payment.approved}.
 * The kitchen does not care about the amount, so it does not declare that field.
 */
public record PaymentApproved(
        String eventId,
        String eventType,
        Instant occurredAt,
        String orderId) {
}
