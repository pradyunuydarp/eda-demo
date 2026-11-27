package com.example.canteen.payment;

import java.math.BigDecimal;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import com.example.canteen.payment.events.ChargePayment;
import com.example.canteen.payment.events.OrderPlaced;
import com.example.canteen.payment.events.PaymentApproved;
import com.example.canteen.payment.events.PaymentDeclined;
import com.example.canteen.payment.events.PaymentResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.amqp.core.Address;
import org.springframework.amqp.core.AmqpTemplate;
import org.springframework.stereotype.Service;

/**
 * Charges the campus card and tells how it went: everyone (broker topology) or the mediator (mediator
 * topology). The business rule and the idempotency are the same in both.
 *
 * <p>This is an <b>idempotent consumer</b>. RabbitMQ delivers "at least once": after a crash or a lost
 * acknowledgement the same message can arrive again. Charging a student twice would be bad, so we
 * remember every {@code eventId} we processed and ignore repeats.
 */
@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    static final BigDecimal CARD_LIMIT = new BigDecimal("100.00");
    static final String DECLINE_REASON = "over the campus card limit";

    /**
     * Event ids we have already handled. In memory, so it is forgotten on restart. A real service stores
     * them in its database, in the same transaction as the payment itself.
     */
    private final Set<String> processedEventIds = ConcurrentHashMap.newKeySet();
    private final AmqpTemplate amqp;

    public PaymentService(AmqpTemplate amqp) {
        this.amqp = amqp;
    }

    /** The business rule, kept pure so it is easy to test: approve up to and including the limit. */
    static boolean approves(BigDecimal total) {
        return total.compareTo(CARD_LIMIT) <= 0;
    }

    /**
     * Broker topology: the business logic of the action for ORDER_PLACED ({@link OrderPlacedListener}).
     * Fires PAYMENT_APPROVED or PAYMENT_DECLINED on canteen.events, for anyone who listens. It does not
     * know who that is.
     *
     * @return {@code true} if a payment event was published, {@code false} for a duplicate.
     */
    public boolean handle(OrderPlaced event) {
        return onlyOnce(OrderPlaced.class, event.eventId(), event.orderId(), () -> {
            if (approves(event.total())) {
                amqp.convertAndSend(MessagingConfig.EXCHANGE, MessagingConfig.PAYMENT_APPROVED,
                        PaymentApproved.of(event.orderId(), event.total()));
                log.info("Payment APPROVED for order {} (total {}) [OrderPlaced {}]",
                        event.orderId(), event.total(), event.eventId());
            } else {
                amqp.convertAndSend(MessagingConfig.EXCHANGE, MessagingConfig.PAYMENT_DECLINED,
                        PaymentDeclined.of(event.orderId(), event.total(), DECLINE_REASON));
                log.info("Payment DECLINED for order {} (total {}, {}) [OrderPlaced {}]",
                        event.orderId(), event.total(), DECLINE_REASON, event.eventId());
            }
        });
    }

    /**
     * Mediator topology: the business logic of the action for CHARGE_PAYMENT ({@link ChargePaymentListener}).
     * Same card-limit rule, same idempotency. Fires PAYMENT_RESULT, but only to {@code replyTo}, the
     * mediator's return address. Nothing goes to canteen.events: the mediator owns the flow and tells
     * the others.
     *
     * @return {@code true} if a result was sent, {@code false} for a duplicate.
     */
    public boolean charge(ChargePayment command, Address replyTo) {
        return onlyOnce(ChargePayment.class, command.eventId(), command.orderId(), () -> {
            boolean approved = approves(command.amount());
            PaymentResult result = approved
                    ? PaymentResult.approved(command.orderId(), command.amount())
                    : PaymentResult.declined(command.orderId(), command.amount(), DECLINE_REASON);
            amqp.convertAndSend(replyTo.getExchangeName(), replyTo.getRoutingKey(), result);
            log.info("Payment {} for order {} (amount {}) [ChargePayment {}] -> replied to {}",
                    approved ? "APPROVED" : "DECLINED", command.orderId(), command.amount(), command.eventId(),
                    replyTo);
        });
    }

    /**
     * The idempotent-consumer rule, shared by both topologies: do {@code work} once per event id.
     * If {@code work} fails we forget the id, so that the retry is allowed to process the event again.
     */
    private boolean onlyOnce(Class<?> eventType, String eventId, String orderId, Runnable work) {
        if (!processedEventIds.add(eventId)) {
            log.info("Duplicate {} {} for order {} ignored (already processed)",
                    eventType.getSimpleName(), eventId, orderId);
            return false;
        }
        try {
            work.run();
            return true;
        } catch (RuntimeException e) {
            processedEventIds.remove(eventId);
            throw e;
        }
    }
}
