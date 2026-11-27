package com.example.canteen.kitchen.events;

import java.time.Instant;
import java.util.List;

/**
 * Consumed in the mediator topology: the event mediator asks us to cook these items. It arrives on our
 * point-to-point channel {@code kitchen-service.prepare-order}. The mediator kept the items from the
 * order, so the ticket carries everything we need (event-carried state).
 */
public record PrepareOrder(
        String eventId,
        String eventType,
        Instant occurredAt,
        String orderId,
        List<Item> items) {

    public record Item(String name, int quantity) {
    }
}
