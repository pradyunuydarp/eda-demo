package com.example.canteen.mediator.events;

import java.time.Instant;
import java.util.List;

/**
 * Sent to kitchen-service's event channel {@code kitchen-service.prepare-order}: cook these items.
 * The items come from the mediator's workflow state (it kept them from OrderPlaced). The kitchen gets
 * all it needs in the message and never asks anyone: event-carried state.
 */
public record PrepareOrder(
        String eventId,
        String eventType,
        Instant occurredAt,
        String orderId,
        List<Item> items) {

    public static final String TYPE = "PrepareOrder";

    /** Same order, same id: a repeated PrepareOrder can be recognised as a repeat. */
    public static PrepareOrder of(String orderId, List<Item> items) {
        return new PrepareOrder(orderId + ":" + TYPE, TYPE, Instant.now(), orderId, List.copyOf(items));
    }
}
