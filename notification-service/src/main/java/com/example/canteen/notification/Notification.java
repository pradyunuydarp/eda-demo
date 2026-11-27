package com.example.canteen.notification;

import java.time.Instant;

/** One line in the feed. */
public record Notification(
        Instant receivedAt,
        String routingKey,
        String eventType,
        String orderId,
        String eventId,
        String message) {
}
