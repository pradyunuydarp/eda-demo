package com.example.canteen.mediator.events;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Consumed from our reply queue {@code order-mediator.payment-result}: how the charge went.
 * {@code approved} is a {@code Boolean}, not a {@code boolean}, so a missing field is noticed
 * (and rejected) instead of silently meaning "declined".
 */
public record PaymentResult(
        String eventId,
        String eventType,
        Instant occurredAt,
        String orderId,
        Boolean approved,
        BigDecimal amount,
        String reason) {
}
