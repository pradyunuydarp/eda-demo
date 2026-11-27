package com.example.canteen.payment;

import java.math.BigDecimal;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import com.example.canteen.payment.events.OrderPlaced;
import com.example.canteen.payment.events.PaymentApproved;
import com.example.canteen.payment.events.PaymentDeclined;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.amqp.core.AmqpTemplate;
import org.springframework.stereotype.Service;

/**
 * Charges the campus card and tells everyone how it went.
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

    /** @return {@code true} if a payment event was published, {@code false} for a duplicate. */
    public boolean handle(OrderPlaced event) {
        if (!processedEventIds.add(event.eventId())) {
            log.info("Duplicate OrderPlaced {} for order {} ignored (already processed)",
                    event.eventId(), event.orderId());
            return false;
        }
        try {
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
            return true;
        } catch (RuntimeException e) {
            // We did not finish, so forget the id: the retry must be allowed to process it again.
            processedEventIds.remove(event.eventId());
            throw e;
        }
    }
}
