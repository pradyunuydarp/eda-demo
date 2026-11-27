package com.example.canteen.order;

import java.math.BigDecimal;
import java.time.Instant;

import com.example.canteen.order.events.OrderStatusChanged;
import com.example.canteen.order.events.PaymentApproved;
import org.junit.jupiter.api.Test;

import org.springframework.amqp.AmqpRejectAndDontRequeueException;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

class OrderEventListenerTest {

    private final OrderService orders = mock(OrderService.class);
    private final OrderEventListener listener = new OrderEventListener(orders);

    @Test
    void paymentApprovedMovesTheOrderToPaid() {
        listener.onPaymentApproved(new PaymentApproved("e-1", "PaymentApproved", Instant.now(), "o-1",
                new BigDecimal("8.20")));

        verify(orders).apply(eq("o-1"), eq(OrderStatus.PAID), eq("PaymentApproved"), eq("e-1"), any(), any());
    }

    @Test
    void eventWithoutOrderIdIsRejectedSoItGoesToTheDeadLetterQueue() {
        PaymentApproved broken = new PaymentApproved("e-1", "PaymentApproved", Instant.now(), null, BigDecimal.ONE);

        assertThatThrownBy(() -> listener.onPaymentApproved(broken))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class);
        verifyNoInteractions(orders);
    }

    @Test
    void statusChangeFromTheMediatorMovesTheOrder() {
        listener.onOrderStatusChanged(new OrderStatusChanged("o-1:READY", "OrderStatusChanged", Instant.now(), "o-1",
                OrderStatus.READY, "ready for pickup, cooked by kitchen-1"));

        verify(orders).apply(eq("o-1"), eq(OrderStatus.READY), eq("OrderStatusChanged"), eq("o-1:READY"), any(), any());
    }

    @Test
    void statusChangeWithoutStatusIsRejected() {
        OrderStatusChanged broken = new OrderStatusChanged("e-1", "OrderStatusChanged", Instant.now(), "o-1", null, "?");

        assertThatThrownBy(() -> listener.onOrderStatusChanged(broken))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class);
        verifyNoInteractions(orders);
    }
}
