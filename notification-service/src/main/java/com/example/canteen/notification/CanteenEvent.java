package com.example.canteen.notification;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Any event on {@code canteen.events}, read as a "tolerant reader": the envelope plus every field
 * notification-service might mention. A field that an event does not have is simply {@code null}.
 * New event types and new fields do not break this service.
 */
public record CanteenEvent(
        String eventId,
        String eventType,
        Instant occurredAt,
        String orderId,
        String customerName,
        BigDecimal total,
        BigDecimal amount,
        String reason,
        String preparedBy) {
}
