package com.example.canteen.mediator.events;

import java.time.Instant;

/**
 * Sent to order-service's event channel {@code order-service.order-status}: the order's new status
 * ({@code PAID}, {@code DECLINED} or {@code READY}) and a short note for the order's history.
 *
 * <p>The id is made from the order id and the status, so a repeat is easy to spot. order-service would
 * ignore it anyway: an order only moves forward.
 */
public record OrderStatusChanged(
        String eventId,
        String eventType,
        Instant occurredAt,
        String orderId,
        String status,
        String note) {

    public static final String TYPE = "OrderStatusChanged";

    public static OrderStatusChanged of(String orderId, String status, String note) {
        return new OrderStatusChanged(orderId + ":" + status, TYPE, Instant.now(), orderId, status, note);
    }
}
