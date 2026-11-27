package com.example.canteen.mediator.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

/**
 * Consumed from our event queue: the initial event, sent by order-service for a mediated order.
 * It is the same JSON that order-service publishes on {@code canteen.events} in the broker topology.
 *
 * <p>A tolerant reader: we declare the fields we need. The mediator keeps {@code total} and {@code items}
 * in its workflow state, because later steps need them (payment needs the total, the kitchen the items).
 */
public record OrderPlaced(
        String eventId,
        String eventType,
        Instant occurredAt,
        String orderId,
        List<Item> items,
        BigDecimal total) {
}
