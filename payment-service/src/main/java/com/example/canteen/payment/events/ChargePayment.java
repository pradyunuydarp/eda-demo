package com.example.canteen.payment.events;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Consumed in the mediator topology: the event mediator asks us to charge {@code amount}.
 * It arrives on our point-to-point channel {@code payment-service.charge-payment}.
 */
public record ChargePayment(
        String eventId,
        String eventType,
        Instant occurredAt,
        String orderId,
        BigDecimal amount) {
}
