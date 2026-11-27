package com.example.canteen.payment;

import com.example.canteen.payment.events.ChargePayment;

import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.Address;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

/**
 * Mediator topology: reads our point-to-point channel {@code payment-service.charge-payment}.
 *
 * <p>The event mediator sends a ChargePayment here and puts its return address in the message's
 * {@code reply_to} property ({@code canteen.mediator/order-mediator.payment-result}). We reply there.
 * So payment-service does not need to know who asked, or what happens after the payment.
 */
@Component
class ChargePaymentListener {

    private final PaymentService payments;

    ChargePaymentListener(PaymentService payments) {
        this.payments = payments;
    }

    /**
     * SEA action (mediator topology): invoked by event CHARGE_PAYMENT. Fires PAYMENT_RESULT to the reply
     * address (business logic in {@link PaymentService#charge}). Never calls another action: it does not
     * ask the kitchen to cook; the mediator does that.
     */
    @RabbitListener(queues = MessagingConfig.CHARGE_PAYMENT_QUEUE)
    void onChargePayment(ChargePayment command,
                         @Header(name = AmqpHeaders.REPLY_TO, required = false) String replyTo) {
        if (isBlank(command.eventId()) || isBlank(command.orderId()) || command.amount() == null) {
            throw new AmqpRejectAndDontRequeueException(
                    "Malformed ChargePayment (needs eventId, orderId and amount): " + command);
        }
        if (isBlank(replyTo)) {
            // Nobody to tell the result to. No retry can fix that: send it to the DLQ.
            throw new AmqpRejectAndDontRequeueException("ChargePayment without reply_to: " + command);
        }
        payments.charge(command, new Address(replyTo));
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }
}
