package com.example.canteen.order;

import java.util.Locale;

/**
 * Which event-handling topology runs an order (README, section 3). Chosen per order with
 * {@code POST /orders?topology=broker|mediator}; the default is {@code broker}.
 */
public enum Topology {

    /** No coordinator. OrderPlaced goes to the topic exchange canteen.events; each service reacts and publishes the next event. */
    BROKER,

    /** A central event mediator. OrderPlaced goes to the mediator's event queue; the mediator runs the steps. */
    MEDIATOR;

    /** "broker" or "mediator", in any letter case. */
    static Topology parse(String value) {
        try {
            return valueOf(value.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException | NullPointerException e) {
            throw new IllegalArgumentException("topology must be broker or mediator, not '" + value + "'");
        }
    }
}
