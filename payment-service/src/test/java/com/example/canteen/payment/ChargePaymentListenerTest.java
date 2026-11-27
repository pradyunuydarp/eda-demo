package com.example.canteen.payment;

import java.math.BigDecimal;
import java.time.Instant;

import com.example.canteen.payment.events.ChargePayment;
import com.example.canteen.payment.events.PaymentResult;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.AmqpTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

/** Mediator topology: ChargePayment in, PaymentResult out to the reply address. A mocked AmqpTemplate. */
class ChargePaymentListenerTest {

    private static final String REPLY_TO = "canteen.mediator/order-mediator.payment-result";

    private final AmqpTemplate amqp = mock(AmqpTemplate.class);
    private final ChargePaymentListener listener = new ChargePaymentListener(new PaymentService(amqp));

    @Test
    void cheapOrderIsApprovedAndTheResultGoesToTheReplyAddress() {
        listener.onChargePayment(charge("c-1", "o-1", "7.00"), REPLY_TO);

        ArgumentCaptor<PaymentResult> result = ArgumentCaptor.forClass(PaymentResult.class);
        verify(amqp).convertAndSend(eq("canteen.mediator"), eq("order-mediator.payment-result"), result.capture());
        assertThat(result.getValue().approved()).isTrue();
        assertThat(result.getValue().orderId()).isEqualTo("o-1");
        assertThat(result.getValue().amount()).isEqualByComparingTo("7.00");
    }

    @Test
    void expensiveOrderIsDeclinedWithTheSameRuleAsInTheBrokerTopology() {
        listener.onChargePayment(charge("c-1", "o-1", "120.00"), REPLY_TO);

        ArgumentCaptor<PaymentResult> result = ArgumentCaptor.forClass(PaymentResult.class);
        verify(amqp).convertAndSend(eq("canteen.mediator"), eq("order-mediator.payment-result"), result.capture());
        assertThat(result.getValue().approved()).isFalse();
        assertThat(result.getValue().reason()).isEqualTo("over the campus card limit");
    }

    @Test
    void nothingIsPublishedOnCanteenEventsInTheMediatorTopology() {
        listener.onChargePayment(charge("c-1", "o-1", "7.00"), REPLY_TO);

        verify(amqp, never()).convertAndSend(eq("canteen.events"), anyString(), any(Object.class));
    }

    @Test
    void sameChargeTwiceChargesOnlyOnce() {
        listener.onChargePayment(charge("o-1:ChargePayment", "o-1", "7.00"), REPLY_TO);
        listener.onChargePayment(charge("o-1:ChargePayment", "o-1", "7.00"), REPLY_TO); // redelivered

        verify(amqp, times(1)).convertAndSend(anyString(), anyString(), any(Object.class));
    }

    @Test
    void chargeWithoutReplyAddressIsRejectedSoItGoesToTheDeadLetterQueue() {
        assertThatThrownBy(() -> listener.onChargePayment(charge("c-1", "o-1", "7.00"), null))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class);
        verifyNoInteractions(amqp);
    }

    @Test
    void chargeWithoutAmountIsRejected() {
        assertThatThrownBy(() -> listener.onChargePayment(
                new ChargePayment("c-1", "ChargePayment", Instant.now(), "o-1", null), REPLY_TO))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class);
        verifyNoInteractions(amqp);
    }

    private static ChargePayment charge(String eventId, String orderId, String amount) {
        return new ChargePayment(eventId, "ChargePayment", Instant.now(), orderId, new BigDecimal(amount));
    }
}
