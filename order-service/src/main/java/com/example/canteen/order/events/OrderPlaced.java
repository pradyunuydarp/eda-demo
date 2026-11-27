package com.example.canteen.order.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Published by order-service when a customer places an order. Routing key {@code order.placed}.
 *
 * <p>Every event starts with the same small envelope: {@code eventId} (unique per event, used by
 * idempotent consumers), {@code eventType}, {@code occurredAt} and {@code orderId}. Then the payload.
 *
 * <p>This record is the JSON contract, not the domain model. Other services have their own records
 * for the fields they need; nobody shares this Java class.
 */
public record OrderPlaced(
        String eventId,
        String eventType,
        Instant occurredAt,
        String orderId,
        String customerName,
        List<Item> items,
        BigDecimal total) {

    public static final String TYPE = "OrderPlaced";

    public record Item(String name, int quantity, BigDecimal price) {
    }

    public static OrderPlaced of(String orderId, String customerName, List<Item> items, BigDecimal total) {
        return new OrderPlaced(UUID.randomUUID().toString(), TYPE, Instant.now(),
                orderId, customerName, List.copyOf(items), total);
    }
}
