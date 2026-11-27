package com.example.canteen.payment;

import java.math.BigDecimal;
import java.time.Instant;

import com.example.canteen.payment.events.OrderPlaced;
import com.example.canteen.payment.events.PaymentApproved;
import com.example.canteen.payment.events.PaymentDeclined;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;

import org.springframework.amqp.AmqpConnectException;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.AmqpTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

class PaymentServiceTest {

    private final AmqpTemplate amqp = mock(AmqpTemplate.class);
    private final PaymentService payments = new PaymentService(amqp);

    @ParameterizedTest(name = "total {0} approved? {1}")
    @CsvSource({"99.99, true", "100.00, true", "100.01, false"})
    void approvesUpToAndIncludingTheCardLimit(BigDecimal total, boolean approved) {
        assertThat(PaymentService.approves(total)).isEqualTo(approved);
    }

    @Test
    void cheapOrderPublishesPaymentApproved() {
        payments.handle(orderPlaced("e-1", "o-1", "12.50"));

        ArgumentCaptor<PaymentApproved> event = ArgumentCaptor.forClass(PaymentApproved.class);
        verify(amqp).convertAndSend(eq("canteen.events"), eq("payment.approved"), event.capture());
        assertThat(event.getValue().orderId()).isEqualTo("o-1");
        assertThat(event.getValue().eventType()).isEqualTo("PaymentApproved");
        assertThat(event.getValue().amount()).isEqualByComparingTo("12.50");
    }

    @Test
    void expensiveOrderPublishesPaymentDeclinedWithAReason() {
        payments.handle(orderPlaced("e-1", "o-1", "150.00"));

        ArgumentCaptor<PaymentDeclined> event = ArgumentCaptor.forClass(PaymentDeclined.class);
        verify(amqp).convertAndSend(eq("canteen.events"), eq("payment.declined"), event.capture());
        assertThat(event.getValue().orderId()).isEqualTo("o-1");
        assertThat(event.getValue().reason()).isEqualTo("over the campus card limit");
    }

    @Test
    void sameEventTwiceChargesOnlyOnce() {
        OrderPlaced event = orderPlaced("e-1", "o-1", "12.50");

        boolean first = payments.handle(event);
        boolean second = payments.handle(event); // the broker redelivered it

        assertThat(first).isTrue();
        assertThat(second).isFalse();
        verify(amqp, times(1)).convertAndSend(anyString(), anyString(), any(Object.class));
    }

    @Test
    void differentEventsForTheSameOrderAreNotDuplicates() {
        payments.handle(orderPlaced("e-1", "o-1", "12.50"));
        payments.handle(orderPlaced("e-2", "o-1", "12.50"));

        verify(amqp, times(2)).convertAndSend(anyString(), anyString(), any(Object.class));
    }

    @Test
    void failedPublishIsNotRememberedSoTheRetryCanProcessIt() {
        OrderPlaced event = orderPlaced("e-1", "o-1", "12.50");
        doThrow(new AmqpConnectException(new RuntimeException("broker down")))
                .doNothing()
                .when(amqp).convertAndSend(anyString(), anyString(), any(Object.class));

        assertThatThrownBy(() -> payments.handle(event)).isInstanceOf(AmqpConnectException.class);
        assertThat(payments.handle(event)).isTrue(); // the retry is not treated as a duplicate
    }

    @Test
    void listenerRejectsAMessageWithoutOrderId() {
        OrderPlacedListener listener = new OrderPlacedListener(payments);

        assertThatThrownBy(() -> listener.onOrderPlaced(orderPlaced("e-1", null, "12.50")))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class);
        verifyNoInteractions(amqp);
    }

    private static OrderPlaced orderPlaced(String eventId, String orderId, String total) {
        return new OrderPlaced(eventId, "OrderPlaced", Instant.now(), orderId, new BigDecimal(total));
    }
}
