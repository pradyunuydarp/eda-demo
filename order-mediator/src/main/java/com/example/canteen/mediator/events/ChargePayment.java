package com.example.canteen.mediator.events;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Sent to payment-service's event channel {@code payment-service.charge-payment}: charge this amount.
 * In Richardson's words this is a <i>command message</i>; Richards calls it a processing event.
 *
 * <p>The id is made from the order id, not random: if the mediator ever sends this twice (say, after a
 * crash), payment-service sees the same {@code eventId} and charges only once.
 */
public record ChargePayment(
        String eventId,
        String eventType,
        Instant occurredAt,
        String orderId,
        BigDecimal amount) {

    public static final String TYPE = "ChargePayment";

    public static ChargePayment of(String orderId, BigDecimal amount) {
        return new ChargePayment(orderId + ":" + TYPE, TYPE, Instant.now(), orderId, amount);
    }
}
