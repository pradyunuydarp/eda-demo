package com.example.canteen.kitchen;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

import com.example.canteen.kitchen.events.OrderPrepared;
import com.example.canteen.kitchen.events.OrderReady;
import com.example.canteen.kitchen.events.PaymentApproved;
import com.example.canteen.kitchen.events.PrepareOrder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.Address;
import org.springframework.amqp.core.AmqpTemplate;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

/**
 * Cooks paid orders, one ticket at a time. Tickets come from two queues: PaymentApproved (broker
 * topology) and PrepareOrder (mediator topology). The cooking is the same.
 *
 * <p>Run several instances ({@code docker compose up -d --scale kitchen-service=3}) and they all read
 * from the same queue. RabbitMQ gives each message to exactly one of them: <b>competing consumers</b>.
 * With {@code prefetch: 1} (application.yml) an instance takes the next ticket only after it finished
 * the last one, so a slow cook never sits on a pile of tickets while others are idle.
 */
@Component
class Kitchen {

    private static final Logger log = LoggerFactory.getLogger(Kitchen.class);

    private final AmqpTemplate amqp;
    private final Duration cookTime;
    private final Duration cookJitter;
    /** Which instance are we? In Docker the hostname is the container id, so each replica differs. */
    private final String instance;

    Kitchen(AmqpTemplate amqp,
            @Value("${kitchen.cook-time:2s}") Duration cookTime,
            @Value("${kitchen.cook-jitter:1s}") Duration cookJitter) {
        this.amqp = amqp;
        this.cookTime = cookTime;
        this.cookJitter = cookJitter;
        this.instance = hostname();
    }

    /**
     * SEA action (broker topology): invoked by event PAYMENT_APPROVED ({@code payment.approved}). Fires
     * ORDER_READY ({@code kitchen.order-ready}) on canteen.events. Never calls another action: it does not
     * tell order-service anything directly; order-service listens for ORDER_READY.
     */
    @RabbitListener(queues = MessagingConfig.PAYMENT_APPROVED_QUEUE)
    void onPaymentApproved(PaymentApproved event) {
        if (event.eventId() == null || event.orderId() == null) {
            throw new AmqpRejectAndDontRequeueException("Malformed PaymentApproved: " + event);
        }
        log.info("Kitchen instance {} took the ticket for order {}", instance, event.orderId());
        long millis = cook();
        amqp.convertAndSend(MessagingConfig.EXCHANGE, MessagingConfig.ORDER_READY,
                OrderReady.of(event.orderId(), instance));
        log.info("Order {} is ready, cooked by kitchen instance {} in {} ms", event.orderId(), instance, millis);
    }

    /**
     * SEA action (mediator topology): invoked by event PREPARE_ORDER. Fires ORDER_PREPARED, but only to the
     * mediator's return address in {@code reply_to}. Never calls another action. Same cooking as above; the
     * kitchen does not know whether payment came before it or what happens after it.
     *
     * <p>Idempotency: the kitchen keeps no list of processed ids (with several instances, a redelivered
     * ticket may land on another instance anyway). A repeated ticket is cooked twice at worst, and the
     * mediator ignores the second OrderPrepared: its workflow only moves forward.
     */
    @RabbitListener(queues = MessagingConfig.PREPARE_ORDER_QUEUE)
    void onPrepareOrder(PrepareOrder command,
                        @Header(name = AmqpHeaders.REPLY_TO, required = false) String replyTo) {
        if (command.eventId() == null || command.orderId() == null
                || command.items() == null || command.items().isEmpty()) {
            throw new AmqpRejectAndDontRequeueException("Malformed PrepareOrder (needs ids and items): " + command);
        }
        if (replyTo == null || replyTo.isBlank()) {
            throw new AmqpRejectAndDontRequeueException("PrepareOrder without reply_to: " + command);
        }
        log.info("Kitchen instance {} took the ticket for order {}: {}", instance, command.orderId(),
                command.items().stream().map(i -> i.quantity() + " x " + i.name()).toList());
        long millis = cook();
        Address reply = new Address(replyTo);
        amqp.convertAndSend(reply.getExchangeName(), reply.getRoutingKey(),
                OrderPrepared.of(command.orderId(), instance));
        log.info("Order {} is prepared, cooked by kitchen instance {} in {} ms -> replied to {}",
                command.orderId(), instance, millis, reply);
    }

    String instance() {
        return instance;
    }

    /** Pretend to cook: sleep for cook-time plus a random part of cook-jitter (2-3 s by default). */
    private long cook() {
        long millis = cookTime.toMillis();
        if (!cookJitter.isZero()) {
            millis += ThreadLocalRandom.current().nextLong(cookJitter.toMillis() + 1);
        }
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while cooking", e);
        }
        return millis;
    }

    private static String hostname() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            return "kitchen";
        }
    }
}
