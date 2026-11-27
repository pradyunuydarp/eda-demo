package com.example.canteen.notification;

import java.math.BigDecimal;
import java.time.Instant;

import org.junit.jupiter.api.Test;

import org.springframework.amqp.AmqpRejectAndDontRequeueException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NotificationListenerTest {

    private final NotificationFeed feed = new NotificationFeed(100);
    private final NotificationListener listener = new NotificationListener(feed);

    @Test
    void everyEventBecomesANotification() {
        listener.onEvent(event("OrderPlaced", "o-1"), "order.placed");
        listener.onEvent(event("PaymentApproved", "o-1"), "payment.approved");

        assertThat(feed.newestFirst()).extracting(Notification::eventType)
                .containsExactly("PaymentApproved", "OrderPlaced");
        assertThat(feed.newestFirst().getFirst().routingKey()).isEqualTo("payment.approved");
    }

    @Test
    void messagesAreFriendly() {
        CanteenEvent declined = new CanteenEvent("e-1", "PaymentDeclined", Instant.now(), "o-1",
                null, null, new BigDecimal("150.00"), "over the campus card limit", null);

        assertThat(NotificationListener.describe(declined))
                .isEqualTo("Sorry, payment for order o-1 was declined: over the campus card limit.");
    }

    @Test
    void unknownEventTypesStillWork() {
        assertThat(NotificationListener.describe(event("OrderCancelled", "o-1"))).isEqualTo("OrderCancelled for order o-1.");
    }

    @Test
    void eventWithoutEnvelopeIsRejected() {
        assertThatThrownBy(() -> listener.onEvent(event("OrderPlaced", null), "order.placed"))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class);
        assertThat(feed.newestFirst()).isEmpty();
    }

    private static CanteenEvent event(String type, String orderId) {
        return new CanteenEvent("e-" + type, type, Instant.now(), orderId, "Asha", BigDecimal.TEN, BigDecimal.TEN,
                null, "kitchen-1");
    }
}
