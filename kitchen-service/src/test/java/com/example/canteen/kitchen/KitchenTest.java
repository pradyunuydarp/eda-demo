package com.example.canteen.kitchen;

import java.time.Duration;
import java.time.Instant;

import java.util.List;

import com.example.canteen.kitchen.events.OrderPrepared;
import com.example.canteen.kitchen.events.OrderReady;
import com.example.canteen.kitchen.events.PaymentApproved;
import com.example.canteen.kitchen.events.PrepareOrder;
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

    @Test
    void mediatedTicketIsCookedAndTheReplyGoesToTheMediatorOnly() {
        kitchen.onPrepareOrder(ticket("o-1", List.of(new PrepareOrder.Item("Pongal", 2))),
                "canteen.mediator/order-mediator.order-prepared");

        ArgumentCaptor<OrderPrepared> reply = ArgumentCaptor.forClass(OrderPrepared.class);
        verify(amqp).convertAndSend(eq("canteen.mediator"), eq("order-mediator.order-prepared"), reply.capture());
        assertThat(reply.getValue().orderId()).isEqualTo("o-1");
        assertThat(reply.getValue().eventType()).isEqualTo("OrderPrepared");
        assertThat(reply.getValue().preparedBy()).isEqualTo(kitchen.instance());
        verify(amqp, never()).convertAndSend(eq("canteen.events"), anyString(), any(Object.class));
    }

    @Test
    void mediatedTicketWithoutReplyAddressOrItemsIsRejected() {
        assertThatThrownBy(() -> kitchen.onPrepareOrder(ticket("o-1", List.of(new PrepareOrder.Item("Pongal", 2))), null))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class);
        assertThatThrownBy(() -> kitchen.onPrepareOrder(ticket("o-1", List.of()),
                "canteen.mediator/order-mediator.order-prepared"))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class);
        verifyNoInteractions(amqp);
    }

    private static PrepareOrder ticket(String orderId, List<PrepareOrder.Item> items) {
        return new PrepareOrder(orderId + ":PrepareOrder", "PrepareOrder", Instant.now(), orderId, items);
    }
}
