package com.example.canteen.mediator.events;

import java.time.Instant;

/** Consumed from our reply queue {@code order-mediator.order-prepared}: the kitchen has cooked the order. */
public record OrderPrepared(
        String eventId,
        String eventType,
        Instant occurredAt,
        String orderId,
        String preparedBy) {
}
