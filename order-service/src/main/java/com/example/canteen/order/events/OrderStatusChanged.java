package com.example.canteen.order.events;

import java.time.Instant;

import com.example.canteen.order.OrderStatus;

/**
 * Consumed in the mediator topology: the event mediator tells us an order's new status.
 * It arrives on our point-to-point channel {@code order-service.order-status}.
 * In the broker topology we work the status out from PaymentApproved, PaymentDeclined and OrderReady
 * instead; here the mediator has already decided.
 */
public record OrderStatusChanged(
        String eventId,
        String eventType,
        Instant occurredAt,
        String orderId,
        OrderStatus status,
        String note) {
}
