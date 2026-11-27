package com.example.canteen.kitchen;

import java.time.Duration;
import java.time.Instant;

import com.example.canteen.kitchen.events.OrderReady;
import com.example.canteen.kitchen.events.PaymentApproved;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.AmqpTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

class KitchenTest {

    private final AmqpTemplate amqp = mock(AmqpTemplate.class);
    private final Kitchen kitchen = new Kitchen(amqp, Duration.ZERO, Duration.ZERO); // cook instantly

    @Test
    void paidOrderIsCookedAndOrderReadyIsPublished() {
        kitchen.onPaymentApproved(new PaymentApproved("e-1", "PaymentApproved", Instant.now(), "o-1"));

        ArgumentCaptor<OrderReady> event = ArgumentCaptor.forClass(OrderReady.class);
        verify(amqp).convertAndSend(eq("canteen.events"), eq("kitchen.order-ready"), event.capture());
        assertThat(event.getValue().orderId()).isEqualTo("o-1");
        assertThat(event.getValue().eventType()).isEqualTo("OrderReady");
        assertThat(event.getValue().eventId()).isNotBlank().isNotEqualTo("e-1");
        assertThat(event.getValue().preparedBy()).isEqualTo(kitchen.instance());
    }

    @Test
    void malformedTicketIsRejected() {
        assertThatThrownBy(() -> kitchen.onPaymentApproved(
                new PaymentApproved("e-1", "PaymentApproved", Instant.now(), null)))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class);
        verifyNoInteractions(amqp);
    }
}
