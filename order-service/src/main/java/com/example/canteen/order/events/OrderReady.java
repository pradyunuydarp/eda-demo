package com.example.canteen.order.events;

import java.time.Instant;

/** Consumed: the kitchen finished cooking. Routing key {@code kitchen.order-ready}. */
public record OrderReady(
        String eventId,
        String eventType,
        Instant occurredAt,
        String orderId,
        String preparedBy) {
}
