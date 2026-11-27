package com.example.canteen.kitchen.events;

import java.time.Instant;
import java.util.UUID;

/** Published when the food is ready. Routing key {@code kitchen.order-ready}. */
public record OrderReady(
        String eventId,
        String eventType,
        Instant occurredAt,
        String orderId,
        String preparedBy) {

    public static final String TYPE = "OrderReady";

    public static OrderReady of(String orderId, String preparedBy) {
        return new OrderReady(UUID.randomUUID().toString(), TYPE, Instant.now(), orderId, preparedBy);
    }
}
