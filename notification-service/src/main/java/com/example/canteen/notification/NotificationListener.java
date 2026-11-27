package com.example.canteen.notification;

import java.time.Instant;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

/**
 * Gets a copy of every event (its queue is bound with "#") and turns it into a friendly message.
 *
 * <p>This shows <b>publish-subscribe</b>: one OrderPlaced goes to payment-service AND to us, through
 * two different queues. Neither consumer knows about the other, and the publisher knows about neither.
 */
@Component
class NotificationListener {

    private static final Logger log = LoggerFactory.getLogger(NotificationListener.class);

    private final NotificationFeed feed;

    NotificationListener(NotificationFeed feed) {
        this.feed = feed;
    }

    /**
     * SEA action (broker topology): invoked by every event on canteen.events ({@code #}). Changes no order
     * and fires no event; never calls another action. In the mediator topology nothing reaches it: the
     * processors reply to the mediator, not to canteen.events.
     */
    @RabbitListener(queues = MessagingConfig.ALL_EVENTS_QUEUE)
    void onEvent(CanteenEvent event, @Header(AmqpHeaders.RECEIVED_ROUTING_KEY) String routingKey) {
        if (event.eventId() == null || event.eventType() == null || event.orderId() == null) {
            throw new AmqpRejectAndDontRequeueException("Malformed event on " + routingKey + ": " + event);
        }
        String message = describe(event);
        feed.add(new Notification(Instant.now(), routingKey, event.eventType(), event.orderId(),
                event.eventId(), message));
        log.info("[{}] {}", routingKey, message);
    }

    static String describe(CanteenEvent e) {
        String order = "order " + e.orderId();
        return switch (e.eventType()) {
            case "OrderPlaced" -> "Thanks " + e.customerName() + ", we got your " + order
                    + " (total " + e.total() + ").";
            case "PaymentApproved" -> "Payment of " + e.amount() + " approved for " + order + ". Cooking soon!";
            case "PaymentDeclined" -> "Sorry, payment for " + order + " was declined: " + e.reason() + ".";
            case "OrderReady" -> "Your " + order + " is ready for pickup (cooked by " + e.preparedBy() + ").";
            default -> e.eventType() + " for " + order + ".";
        };
    }
}
