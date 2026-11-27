package com.example.canteen.order;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The state machine on its own: no Spring, no RabbitMQ. */
class OrderTest {

    @ParameterizedTest(name = "{0} -> {1} allowed? {2}")
    @CsvSource({
            // the normal saga
            "PENDING,  PAID,     true",
            "PENDING,  DECLINED, true",
            "PAID,     READY,    true",
            // OrderReady may overtake PaymentApproved (different queues)
            "PENDING,  READY,    true",
            // duplicates
            "PAID,     PAID,     false",
            "DECLINED, DECLINED, false",
            "READY,    READY,    false",
            // stale or impossible events: an order never moves backwards
            "READY,    PAID,     false",
            "PAID,     DECLINED, false",
            "DECLINED, PAID,     false",
            "DECLINED, READY,    false",
            "PAID,     PENDING,  false",
    })
    void movesOnlyForward(OrderStatus from, OrderStatus to, boolean allowed) {
        Order order = new Order("o-1", "Asha", List.of(), BigDecimal.ZERO, from, Topology.BROKER, Instant.now(),
                List.of());

        assertThat(order.canMoveTo(to)).isEqualTo(allowed);
    }

    @Test
    void totalIsTheSumOfQuantityTimesPrice() {
        Order order = Order.place("Asha", List.of(
                new OrderItem("Masala dosa", 2, new BigDecimal("3.50")),
                new OrderItem("Filter coffee", 1, new BigDecimal("1.20"))), Topology.BROKER);

        assertThat(order.total()).isEqualByComparingTo("8.20");
        assertThat(order.status()).isEqualTo(OrderStatus.PENDING);
    }

    @ParameterizedTest(name = "\"{0}\" -> {1}")
    @CsvSource({"broker, BROKER", "mediator, MEDIATOR", "Mediator, MEDIATOR", "' broker ', BROKER"})
    void topologyNamesAreReadInAnyLetterCase(String value, Topology expected) {
        assertThat(Topology.parse(value)).isEqualTo(expected);
    }

    @Test
    void anUnknownTopologyIsAnError() {
        assertThatThrownBy(() -> Topology.parse("telepathy"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("broker or mediator");
    }
}
