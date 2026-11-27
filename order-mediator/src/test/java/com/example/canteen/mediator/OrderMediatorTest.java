package com.example.canteen.mediator;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import com.example.canteen.mediator.events.ChargePayment;
import com.example.canteen.mediator.events.Item;
import com.example.canteen.mediator.events.OrderPlaced;
import com.example.canteen.mediator.events.OrderPrepared;
import com.example.canteen.mediator.events.OrderStatusChanged;
import com.example.canteen.mediator.events.PaymentResult;
import com.example.canteen.mediator.events.PrepareOrder;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import org.springframework.amqp.AmqpConnectException;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.AmqpTemplate;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessagePostProcessor;
import org.springframework.amqp.core.MessageProperties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;

/** The listeners with a mocked AmqpTemplate: what the mediator sends, where, and with which reply address. */
class OrderMediatorTest {

    private final AmqpTemplate amqp = mock(AmqpTemplate.class);
    private final OrderWorkflows workflows = new OrderWorkflows();
    private final OrderMediator mediator = new OrderMediator(workflows, amqp);

    @Test
    void orderPlacedSendsChargePaymentToPaymentServiceWithAReturnAddress() {
        mediator.onOrderPlaced(orderPlaced("o-1"));

        ArgumentCaptor<ChargePayment> charge = ArgumentCaptor.forClass(ChargePayment.class);
        ArgumentCaptor<MessagePostProcessor> postProcessor = ArgumentCaptor.forClass(MessagePostProcessor.class);
        verify(amqp).convertAndSend(eq("canteen.mediator"), eq("payment-service.charge-payment"),
                charge.capture(), postProcessor.capture());
        assertThat(charge.getValue().orderId()).isEqualTo("o-1");
        assertThat(replyToSetBy(postProcessor.getValue())).isEqualTo("canteen.mediator/order-mediator.payment-result");
        verifyNoMoreInteractions(amqp);
    }

    @Test
    void approvedPaymentSendsPaidToOrderServiceAndATicketToTheKitchen() {
        mediator.onOrderPlaced(orderPlaced("o-1"));

        mediator.onPaymentResult(new PaymentResult("p-1", "PaymentResult", Instant.now(), "o-1", true,
                new BigDecimal("7.00"), null));

        ArgumentCaptor<OrderStatusChanged> status = ArgumentCaptor.forClass(OrderStatusChanged.class);
        verify(amqp).convertAndSend(eq("canteen.mediator"), eq("order-service.order-status"), status.capture());
        assertThat(status.getValue().status()).isEqualTo("PAID");
        verify(amqp).convertAndSend(eq("canteen.mediator"), eq("kitchen-service.prepare-order"),
                any(PrepareOrder.class), any(MessagePostProcessor.class));
    }

    @Test
    void nothingIsEverPublishedOnTheBrokerTopologysExchange() {
        mediator.onOrderPlaced(orderPlaced("o-1"));
        mediator.onPaymentResult(new PaymentResult("p-1", "PaymentResult", Instant.now(), "o-1", true,
                new BigDecimal("7.00"), null));
        mediator.onOrderPrepared(new OrderPrepared("k-1", "OrderPrepared", Instant.now(), "o-1", "kitchen-1"));

        verify(amqp, never()).convertAndSend(eq("canteen.events"), anyString(), any(Object.class));
        assertThat(workflows.find("o-1")).get().extracting(OrderWorkflows.Workflow::state)
                .isEqualTo(OrderWorkflows.State.COMPLETED);
    }

    @Test
    void replyForAnUnknownOrderIsAcknowledgedAndIgnored() {
        mediator.onOrderPrepared(new OrderPrepared("k-1", "OrderPrepared", Instant.now(), "nobody", "kitchen-1"));

        verifyNoInteractions(amqp);
    }

    @Test
    void malformedMessagesAreRejectedSoTheyGoToTheDeadLetterQueue() {
        OrderPlaced noItems = new OrderPlaced("e-1", "OrderPlaced", Instant.now(), "o-1", List.of(), BigDecimal.ONE);
        PaymentResult noVerdict = new PaymentResult("p-1", "PaymentResult", Instant.now(), "o-1", null, null, null);
        OrderPrepared noOrderId = new OrderPrepared("k-1", "OrderPrepared", Instant.now(), null, "kitchen-1");

        assertThatThrownBy(() -> mediator.onOrderPlaced(noItems)).isInstanceOf(AmqpRejectAndDontRequeueException.class);
        assertThatThrownBy(() -> mediator.onPaymentResult(noVerdict)).isInstanceOf(AmqpRejectAndDontRequeueException.class);
        assertThatThrownBy(() -> mediator.onOrderPrepared(noOrderId)).isInstanceOf(AmqpRejectAndDontRequeueException.class);
        verifyNoInteractions(amqp);
    }

    @Test
    void whenSendingFailsTheStepIsUndoneSoTheRetryCanDoItAgain() {
        doThrow(new AmqpConnectException(new RuntimeException("broker down")))
                .doNothing()
                .when(amqp).convertAndSend(anyString(), anyString(), any(Object.class), any(MessagePostProcessor.class));

        assertThatThrownBy(() -> mediator.onOrderPlaced(orderPlaced("o-1"))).isInstanceOf(AmqpConnectException.class);
        assertThat(workflows.find("o-1")).isEmpty();

        mediator.onOrderPlaced(orderPlaced("o-1")); // Spring's retry
        assertThat(workflows.find("o-1")).get().extracting(OrderWorkflows.Workflow::state)
                .isEqualTo(OrderWorkflows.State.WAITING_FOR_PAYMENT);
    }

    private static OrderPlaced orderPlaced(String orderId) {
        return new OrderPlaced("e-" + orderId, "OrderPlaced", Instant.now(), orderId,
                List.of(new Item("Pongal", 2)), new BigDecimal("7.00"));
    }

    private static String replyToSetBy(MessagePostProcessor postProcessor) {
        Message message = postProcessor.postProcessMessage(new Message(new byte[0], new MessageProperties()));
        return message.getMessageProperties().getReplyTo();
    }
}
