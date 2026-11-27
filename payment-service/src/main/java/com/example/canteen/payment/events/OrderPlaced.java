package com.example.canteen.payment.events;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Consumed: a customer placed an order. Routing key {@code order.placed}.
 *
 * <p>payment-service only declares the fields it needs (a "tolerant reader"). The JSON also has
 * customerName and items; they are simply ignored. So order-service can add fields without
 * breaking us.
 */
public record OrderPlaced(
        String eventId,
        String eventType,
        Instant occurredAt,
        String orderId,
        BigDecimal total) {
}
