package com.example.canteen.mediator;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import com.example.canteen.mediator.OrderWorkflows.Decision;
import com.example.canteen.mediator.OrderWorkflows.Outcome;
import com.example.canteen.mediator.OrderWorkflows.Send;
import com.example.canteen.mediator.OrderWorkflows.State;
import com.example.canteen.mediator.events.ChargePayment;
import com.example.canteen.mediator.events.Item;
import com.example.canteen.mediator.events.OrderPlaced;
import com.example.canteen.mediator.events.OrderPrepared;
import com.example.canteen.mediator.events.OrderStatusChanged;
import com.example.canteen.mediator.events.PaymentResult;
import com.example.canteen.mediator.events.PrepareOrder;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** The mediator's rules on their own: no Spring, no RabbitMQ. One message in, a decision out. */
class OrderWorkflowsTest {

    private final OrderWorkflows workflows = new OrderWorkflows();

    @Test
    void orderPlacedStartsAWorkflowAndAsksPaymentServiceToCharge() {
        Decision decision = workflows.start(orderPlaced("o-1", "7.00"));

        assertThat(decision.outcome()).isEqualTo(Outcome.ADVANCED);
        assertThat(decision.before()).isNull();
        assertThat(decision.after()).isEqualTo(State.WAITING_FOR_PAYMENT);
        Send send = decision.sends().getFirst();
        assertThat(decision.sends()).hasSize(1);
        assertThat(send.channel()).isEqualTo("payment-service.charge-payment");
        assertThat(send.replyTo()).isEqualTo("canteen.mediator/order-mediator.payment-result");
        ChargePayment charge = (ChargePayment) send.message();
        assertThat(charge.orderId()).isEqualTo("o-1");
        assertThat(charge.amount()).isEqualByComparingTo("7.00");
        assertThat(charge.eventType()).isEqualTo("ChargePayment");
    }

    @Test
    void happyPathGoesWaitingForPaymentThenWaitingForKitchenThenCompleted() {
        workflows.start(orderPlaced("o-1", "7.00"));

        Decision paid = workflows.paymentResult(approved("o-1", "7.00"));
        assertThat(paid.outcome()).isEqualTo(Outcome.ADVANCED);
        assertThat(paid.before()).isEqualTo(State.WAITING_FOR_PAYMENT);
        assertThat(paid.after()).isEqualTo(State.WAITING_FOR_KITCHEN);
        assertThat(paid.sends()).extracting(Send::channel)
                .containsExactly("order-service.order-status", "kitchen-service.prepare-order");
        assertThat(status(paid.sends().get(0))).isEqualTo("PAID");
        assertThat(paid.sends().get(0).replyTo()).isNull(); // a status update needs no reply
        PrepareOrder ticket = (PrepareOrder) paid.sends().get(1).message();
        assertThat(ticket.items()).containsExactly(new Item("Pongal", 2)); // the data travels with the message
        assertThat(paid.sends().get(1).replyTo()).isEqualTo("canteen.mediator/order-mediator.order-prepared");

        Decision ready = workflows.orderPrepared(prepared("o-1"));
        assertThat(ready.outcome()).isEqualTo(Outcome.ADVANCED);
        assertThat(ready.after()).isEqualTo(State.COMPLETED);
        assertThat(ready.sends()).singleElement().satisfies(send -> {
            assertThat(send.channel()).isEqualTo("order-service.order-status");
            assertThat(status(send)).isEqualTo("READY");
        });
        assertThat(workflows.find("o-1")).get().extracting(OrderWorkflows.Workflow::state).isEqualTo(State.COMPLETED);
    }

    @Test
    void declinedPaymentEndsTheWorkflowAndTheKitchenIsNeverAsked() {
        workflows.start(orderPlaced("o-1", "120.00"));

        Decision declined = workflows.paymentResult(declined("o-1", "120.00"));

        assertThat(declined.after()).isEqualTo(State.DECLINED);
        assertThat(declined.sends()).singleElement().satisfies(send -> {
            assertThat(send.channel()).isEqualTo("order-service.order-status");
            assertThat(status(send)).isEqualTo("DECLINED");
            assertThat(((OrderStatusChanged) send.message()).note()).contains("over the campus card limit");
        });
    }

    @Test
    void duplicateOrderPlacedIsIgnored() {
        workflows.start(orderPlaced("o-1", "7.00"));

        Decision again = workflows.start(orderPlaced("o-1", "7.00"));

        assertThat(again.outcome()).isEqualTo(Outcome.IGNORED);
        assertThat(again.sends()).isEmpty();
    }

    @Test
    void duplicatePaymentResultIsIgnored() {
        workflows.start(orderPlaced("o-1", "7.00"));
        workflows.paymentResult(approved("o-1", "7.00"));

        Decision again = workflows.paymentResult(approved("o-1", "7.00"));

        assertThat(again.outcome()).isEqualTo(Outcome.IGNORED);
        assertThat(again.before()).isEqualTo(State.WAITING_FOR_KITCHEN);
        assertThat(again.sends()).isEmpty(); // no second ticket for the kitchen
    }

    @Test
    void lateRepliesAfterTheEndAreIgnored() {
        workflows.start(orderPlaced("o-1", "120.00"));
        workflows.paymentResult(declined("o-1", "120.00"));

        assertThat(workflows.paymentResult(approved("o-1", "120.00")).outcome()).isEqualTo(Outcome.IGNORED);
        assertThat(workflows.orderPrepared(prepared("o-1")).outcome()).isEqualTo(Outcome.IGNORED);
        assertThat(workflows.find("o-1")).get().extracting(OrderWorkflows.Workflow::state).isEqualTo(State.DECLINED);
    }

    @Test
    void orderPreparedBeforePaymentIsIgnored() {
        workflows.start(orderPlaced("o-1", "7.00"));

        Decision early = workflows.orderPrepared(prepared("o-1")); // nobody asked the kitchen yet

        assertThat(early.outcome()).isEqualTo(Outcome.IGNORED);
        assertThat(workflows.find("o-1")).get().extracting(OrderWorkflows.Workflow::state)
                .isEqualTo(State.WAITING_FOR_PAYMENT);
    }

    @Test
    void repliesForAnUnknownOrderAreIgnored() {
        Decision payment = workflows.paymentResult(approved("no-such-order", "7.00"));
        Decision kitchen = workflows.orderPrepared(prepared("no-such-order"));

        assertThat(payment.outcome()).isEqualTo(Outcome.UNKNOWN_ORDER);
        assertThat(kitchen.outcome()).isEqualTo(Outcome.UNKNOWN_ORDER);
        assertThat(payment.sends()).isEmpty();
        assertThat(kitchen.sends()).isEmpty();
        assertThat(workflows.find("no-such-order")).isEmpty();
    }

    @Test
    void rollBackPutsTheWorkflowBackSoARetryCanRedoTheStep() {
        Decision start = workflows.start(orderPlaced("o-1", "7.00"));
        workflows.rollBack(start);
        assertThat(workflows.find("o-1")).isEmpty();
        assertThat(workflows.start(orderPlaced("o-1", "7.00")).outcome()).isEqualTo(Outcome.ADVANCED);

        Decision paid = workflows.paymentResult(approved("o-1", "7.00"));
        workflows.rollBack(paid);
        assertThat(workflows.find("o-1")).get().extracting(OrderWorkflows.Workflow::state)
                .isEqualTo(State.WAITING_FOR_PAYMENT);
        assertThat(workflows.paymentResult(approved("o-1", "7.00")).sends()).hasSize(2);
    }

    @Test
    void repeatedCommandsCarryTheSameIdSoProcessorsCanSpotThem() {
        ChargePayment first = (ChargePayment) workflows.start(orderPlaced("o-1", "7.00")).sends().getFirst().message();
        ChargePayment second = ChargePayment.of("o-1", new BigDecimal("7.00"));

        assertThat(first.eventId()).isEqualTo(second.eventId());
    }

    private static OrderPlaced orderPlaced(String orderId, String total) {
        return new OrderPlaced("e-" + orderId, "OrderPlaced", Instant.now(), orderId,
                List.of(new Item("Pongal", 2)), new BigDecimal(total));
    }

    private static PaymentResult approved(String orderId, String amount) {
        return new PaymentResult("p-" + orderId, "PaymentResult", Instant.now(), orderId, true,
                new BigDecimal(amount), null);
    }

    private static PaymentResult declined(String orderId, String amount) {
        return new PaymentResult("p-" + orderId, "PaymentResult", Instant.now(), orderId, false,
                new BigDecimal(amount), "over the campus card limit");
    }

    private static OrderPrepared prepared(String orderId) {
        return new OrderPrepared("k-" + orderId, "OrderPrepared", Instant.now(), orderId, "kitchen-1");
    }

    private static String status(Send send) {
        return ((OrderStatusChanged) send.message()).status();
    }
}
