package com.example.canteen.kitchen;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

import com.example.canteen.kitchen.events.OrderReady;
import com.example.canteen.kitchen.events.PaymentApproved;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.AmqpTemplate;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Cooks paid orders, one ticket at a time.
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
