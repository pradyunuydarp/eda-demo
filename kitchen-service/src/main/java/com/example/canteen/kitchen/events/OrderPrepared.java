package com.example.canteen.kitchen.events;

import java.time.Instant;
import java.util.UUID;

/**
 * Our reply to a PrepareOrder (mediator topology): the food is ready. It goes to the address in the
 * request's reply_to property, not to canteen.events.
 */
public record OrderPrepared(
        String eventId,
        String eventType,
        Instant occurredAt,
        String orderId,
        String preparedBy) {

    public static final String TYPE = "OrderPrepared";

    public static OrderPrepared of(String orderId, String preparedBy) {
        return new OrderPrepared(UUID.randomUUID().toString(), TYPE, Instant.now(), orderId, preparedBy);
    }
}
