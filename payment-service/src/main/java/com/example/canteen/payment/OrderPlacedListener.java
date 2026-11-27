package com.example.canteen.payment;

import com.example.canteen.payment.events.OrderPlaced;

import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

/**
 * Broker topology: reads {@code payment-service.order-placed}. The JSON body becomes an {@link OrderPlaced}
 * because that is the parameter type.
 */
@Component
class OrderPlacedListener {

    private final PaymentService payments;

    OrderPlacedListener(PaymentService payments) {
        this.payments = payments;
    }

    /**
     * SEA action (broker topology): invoked by event ORDER_PLACED ({@code order.placed}). Fires
     * PAYMENT_APPROVED or PAYMENT_DECLINED (business logic in {@link PaymentService#handle}).
     * Never calls another action: it does not tell the kitchen to cook; the kitchen listens.
     */
    @RabbitListener(queues = MessagingConfig.ORDER_PLACED_QUEUE)
    void onOrderPlaced(OrderPlaced event) {
        if (isBlank(event.eventId()) || isBlank(event.orderId()) || event.total() == null) {
            // A poison message: no retry can fix it. Reject it without requeue -> it goes to the DLQ.
            throw new AmqpRejectAndDontRequeueException(
                    "Malformed OrderPlaced (needs eventId, orderId and total): " + event);
        }
        payments.handle(event);
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }
}
