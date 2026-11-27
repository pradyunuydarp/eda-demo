package com.example.canteen.order;

import java.math.BigDecimal;
import java.util.List;

import com.example.canteen.order.OrderService.Outcome;
import com.example.canteen.order.events.OrderPlaced;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import org.springframework.amqp.core.AmqpTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

/** OrderService with a mocked AmqpTemplate: we check what it publishes and how it reacts to events. */
class OrderServiceTest {

    private AmqpTemplate amqp;
    private OrderService orders;

    @BeforeEach
    void setUp() {
        amqp = mock(AmqpTemplate.class);
        orders = new OrderService(amqp);
    }

    @Test
    void placeStoresAPendingOrderAndPublishesOrderPlaced() {
        Order order = placeCheapOrder();

        ArgumentCaptor<OrderPlaced> event = ArgumentCaptor.forClass(OrderPlaced.class);
        verify(amqp).convertAndSend(eq("canteen.events"), eq("order.placed"), event.capture());

        assertThat(order.status()).isEqualTo(OrderStatus.PENDING);
        assertThat(order.topology()).isEqualTo(Topology.BROKER); // the default
        assertThat(orders.find(order.id())).contains(order);
        assertThat(event.getValue().orderId()).isEqualTo(order.id());
        assertThat(event.getValue().eventType()).isEqualTo("OrderPlaced");
        assertThat(event.getValue().eventId()).isNotBlank();
        assertThat(event.getValue().total()).isEqualByComparingTo("8.20");
        assertThat(event.getValue().items()).hasSize(2);
        assertThat(order.history()).singleElement()
                .satisfies(h -> assertThat(h.eventId()).isEqualTo(event.getValue().eventId()));
    }

    @Test
    void mediatedOrderGoesToTheMediatorsEventQueueAndNotToTheTopicExchange() {
        Order order = orders.place("Asha", List.of(new OrderItem("Pongal", 2, new BigDecimal("3.50"))),
                Topology.MEDIATOR);

        ArgumentCaptor<OrderPlaced> event = ArgumentCaptor.forClass(OrderPlaced.class);
        verify(amqp).convertAndSend(eq("canteen.mediator"), eq("order-mediator.order-placed"), event.capture());
        verifyNoMoreInteractions(amqp); // nothing on canteen.events

        assertThat(order.topology()).isEqualTo(Topology.MEDIATOR);
        assertThat(order.status()).isEqualTo(OrderStatus.PENDING);
        assertThat(event.getValue().orderId()).isEqualTo(order.id());
        assertThat(event.getValue().total()).isEqualByComparingTo("7.00");
        assertThat(order.history()).singleElement()
                .satisfies(h -> assertThat(h.note()).contains("event mediator"));
    }

    @Test
    void mediatedOrderMovesWithTheMediatorsStatusChanges() {
        Order order = orders.place("Asha", List.of(new OrderItem("Pongal", 2, new BigDecimal("3.50"))),
                Topology.MEDIATOR);

        assertThat(apply(order.id(), OrderStatus.PAID, "OrderStatusChanged", "o:PAID")).isEqualTo(Outcome.APPLIED);
        assertThat(apply(order.id(), OrderStatus.READY, "OrderStatusChanged", "o:READY")).isEqualTo(Outcome.APPLIED);

        assertThat(orders.find(order.id()).orElseThrow().history()).extracting(HistoryEntry::event)
                .containsExactly("OrderPlaced", "OrderStatusChanged", "OrderStatusChanged");
    }

    @Test
    void happyPathGoesPendingPaidReady() {
        Order order = placeCheapOrder();

        assertThat(apply(order.id(), OrderStatus.PAID, "PaymentApproved", "e-1")).isEqualTo(Outcome.APPLIED);
        assertThat(apply(order.id(), OrderStatus.READY, "OrderReady", "e-2")).isEqualTo(Outcome.APPLIED);

        Order now = orders.find(order.id()).orElseThrow();
        assertThat(now.status()).isEqualTo(OrderStatus.READY);
        assertThat(now.history()).extracting(HistoryEntry::event)
                .containsExactly("OrderPlaced", "PaymentApproved", "OrderReady");
    }

    @Test
    void declinedPaymentEndsTheSaga() {
        Order order = placeCheapOrder();

        assertThat(apply(order.id(), OrderStatus.DECLINED, "PaymentDeclined", "e-1")).isEqualTo(Outcome.APPLIED);
        assertThat(apply(order.id(), OrderStatus.READY, "OrderReady", "e-2")).isEqualTo(Outcome.IGNORED);

        assertThat(orders.find(order.id()).orElseThrow().status()).isEqualTo(OrderStatus.DECLINED);
    }

    @Test
    void duplicateEventIsIgnored() {
        Order order = placeCheapOrder();

        apply(order.id(), OrderStatus.PAID, "PaymentApproved", "e-1");
        Outcome second = apply(order.id(), OrderStatus.PAID, "PaymentApproved", "e-1");

        assertThat(second).isEqualTo(Outcome.IGNORED);
        assertThat(orders.find(order.id()).orElseThrow().history()).hasSize(2); // OrderPlaced + one PaymentApproved
    }

    @Test
    void outOfOrderEventsStillEndReady() {
        Order order = placeCheapOrder();

        // OrderReady overtakes PaymentApproved...
        assertThat(apply(order.id(), OrderStatus.READY, "OrderReady", "e-2")).isEqualTo(Outcome.APPLIED);
        // ...and the late PaymentApproved must not move the order back to PAID.
        assertThat(apply(order.id(), OrderStatus.PAID, "PaymentApproved", "e-1")).isEqualTo(Outcome.IGNORED);

        assertThat(orders.find(order.id()).orElseThrow().status()).isEqualTo(OrderStatus.READY);
    }

    @Test
    void eventForUnknownOrderIsIgnored() {
        Outcome outcome = apply("no-such-order", OrderStatus.PAID, "PaymentApproved", "e-1");

        assertThat(outcome).isEqualTo(Outcome.UNKNOWN_ORDER);
        assertThat(orders.findAll()).isEmpty();
        verifyNoMoreInteractions(amqp);
    }

    private Order placeCheapOrder() {
        return orders.place("Asha", List.of(
                new OrderItem("Masala dosa", 2, new BigDecimal("3.50")),
                new OrderItem("Filter coffee", 1, new BigDecimal("1.20"))));
    }

    private Outcome apply(String orderId, OrderStatus next, String eventType, String eventId) {
        return orders.apply(orderId, next, eventType, eventId, null, "test");
    }
}
