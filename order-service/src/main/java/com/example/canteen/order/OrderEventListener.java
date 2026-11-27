package com.example.canteen.order;

import com.example.canteen.order.events.OrderReady;
import com.example.canteen.order.events.OrderStatusChanged;
import com.example.canteen.order.events.PaymentApproved;
import com.example.canteen.order.events.PaymentDeclined;

import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

/**
 * Turns events from other services into order status changes: the other services' events in the broker
 * topology, the event mediator's status changes in the mediator topology.
 *
 * <p>Each method reads from one of our own queues. The JSON is converted to the parameter type.
 * If a method returns normally, the message is acknowledged and removed from the queue. If it throws,
 * Spring retries (see application.yml) and finally rejects the message, which sends it to the DLQ.
 */
@Component
class OrderEventListener {

    private final OrderService orders;

    OrderEventListener(OrderService orders) {
        this.orders = orders;
    }

    /**
     * SEA action (broker topology): invoked by event PAYMENT_APPROVED ({@code payment.approved}).
     * Moves the order to PAID. Fires no event; never calls another action.
     */
    @RabbitListener(queues = MessagingConfig.PAYMENT_APPROVED_QUEUE)
    void onPaymentApproved(PaymentApproved event) {
        requireEnvelope(event.eventId(), event.orderId(), event);
        orders.apply(event.orderId(), OrderStatus.PAID, "PaymentApproved", event.eventId(),
                event.occurredAt(), "payment of " + event.amount() + " approved");
    }

    /**
     * SEA action (broker topology): invoked by event PAYMENT_DECLINED ({@code payment.declined}).
     * Moves the order to DECLINED. Fires no event; never calls another action.
     */
    @RabbitListener(queues = MessagingConfig.PAYMENT_DECLINED_QUEUE)
    void onPaymentDeclined(PaymentDeclined event) {
        requireEnvelope(event.eventId(), event.orderId(), event);
        orders.apply(event.orderId(), OrderStatus.DECLINED, "PaymentDeclined", event.eventId(),
                event.occurredAt(), "payment declined: " + event.reason());
    }

    /**
     * SEA action (broker topology): invoked by event ORDER_READY ({@code kitchen.order-ready}).
     * Moves the order to READY. Fires no event; never calls another action.
     */
    @RabbitListener(queues = MessagingConfig.ORDER_READY_QUEUE)
    void onOrderReady(OrderReady event) {
        requireEnvelope(event.eventId(), event.orderId(), event);
        orders.apply(event.orderId(), OrderStatus.READY, "OrderReady", event.eventId(),
                event.occurredAt(), "ready for pickup, cooked by " + event.preparedBy());
    }

    /**
     * SEA action (mediator topology): invoked by event ORDER_STATUS_CHANGED, which the event mediator sends
     * to our channel {@code order-service.order-status}. Moves the order to the status the mediator decided.
     * Fires no event; never calls another action. The same forward-only rule makes it idempotent.
     */
    @RabbitListener(queues = MessagingConfig.ORDER_STATUS_QUEUE)
    void onOrderStatusChanged(OrderStatusChanged event) {
        requireEnvelope(event.eventId(), event.orderId(), event);
        if (event.status() == null) {
            throw new AmqpRejectAndDontRequeueException("Malformed OrderStatusChanged (needs status): " + event);
        }
        orders.apply(event.orderId(), event.status(), "OrderStatusChanged", event.eventId(),
                event.occurredAt(), event.status() + " (from order-mediator): " + event.note());
    }

    /** A message without an id or order id can never be processed. Retrying won't help: send it to the DLQ. */
    static void requireEnvelope(String eventId, String orderId, Object event) {
        if (isBlank(eventId) || isBlank(orderId)) {
            throw new AmqpRejectAndDontRequeueException("Malformed event (needs eventId and orderId): " + event);
        }
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }
}
