package com.example.canteen.mediator;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import com.example.canteen.mediator.events.ChargePayment;
import com.example.canteen.mediator.events.Item;
import com.example.canteen.mediator.events.OrderPlaced;
import com.example.canteen.mediator.events.OrderPrepared;
import com.example.canteen.mediator.events.OrderStatusChanged;
import com.example.canteen.mediator.events.PaymentResult;
import com.example.canteen.mediator.events.PrepareOrder;

/**
 * The mediator's memory and its rules: one workflow per order, and what to do after each message.
 *
 * <p><b>Where does the state live?</b> (the EDA lecture's "missing piece"). In this project:
 * <ul>
 *   <li>the mediator holds the <b>workflow state</b>: which step each order is at, plus the order data the
 *       later steps need (the total for payment, the items for the kitchen);</li>
 *   <li>every message <b>carries the data</b> its receiver needs, so no processor has to look anything up;</li>
 *   <li>each service keeps its <b>own data</b> (database per service): order-service owns the order,
 *       payment-service its processed payments. Nobody shares a database.</li>
 * </ul>
 * The lecture's alternative is a shared database: messages carry only ids, and every processor reads and
 * writes the same tables. See the README, section 3.1, for what each choice costs.
 *
 * <p>Plain Java: no Spring, no RabbitMQ. Each method takes one incoming message and returns a
 * {@link Decision}: the state before and after, and the messages to send. {@link OrderMediator} does the
 * sending. That keeps the rules easy to read and to test.
 *
 * <p>The state is in memory, so a restart forgets running workflows (try it in docs/LAB.md, step 5).
 * A real mediator stores its workflows in its own database.
 */
class OrderWorkflows {

    /** Where an order's workflow is. The two WAITING states say which reply the mediator expects next. */
    enum State { WAITING_FOR_PAYMENT, WAITING_FOR_KITCHEN, COMPLETED, DECLINED }

    /** One running workflow: its state, plus the order data that later steps need. */
    record Workflow(String orderId, BigDecimal total, List<Item> items, State state) {

        Workflow {
            items = List.copyOf(items);
        }

        Workflow moveTo(State next) {
            return new Workflow(orderId, total, items, next);
        }
    }

    /** One message to send: the event channel (a queue on canteen.mediator), the message, and the reply address. */
    record Send(String channel, Object message, String replyTo) {

        /** For the log: "ChargePayment", or "OrderStatusChanged(PAID)". */
        String describe() {
            return switch (message) {
                case OrderStatusChanged status -> OrderStatusChanged.TYPE + "(" + status.status() + ")";
                default -> message.getClass().getSimpleName();
            };
        }
    }

    /** What handling one message did. */
    enum Outcome { ADVANCED, IGNORED, UNKNOWN_ORDER }

    /** The result of one step: what happened, the state before and after, and what to send next. */
    record Decision(Outcome outcome, String orderId, State before, State after, List<Send> sends) {

        Decision {
            sends = List.copyOf(sends);
        }
    }

    private final Map<String, Workflow> workflows = new HashMap<>();

    /**
     * Step 1. The initial event arrived on our event queue: start a workflow, ask payment-service to charge.
     * A second OrderPlaced for the same order (a redelivery) changes nothing.
     */
    synchronized Decision start(OrderPlaced event) {
        Workflow existing = workflows.get(event.orderId());
        if (existing != null) {
            return ignored(existing);
        }
        Workflow workflow = new Workflow(event.orderId(), event.total(), event.items(), State.WAITING_FOR_PAYMENT);
        workflows.put(workflow.orderId(), workflow);
        return advanced(null, workflow, List.of(
                new Send(MessagingConfig.CHARGE_PAYMENT_CHANNEL,
                        ChargePayment.of(workflow.orderId(), workflow.total()),
                        MessagingConfig.PAYMENT_RESULT_REPLY_TO)));
    }

    /**
     * Step 2. payment-service replied. Approved: tell order-service PAID and send the ticket to the kitchen.
     * Declined: tell order-service DECLINED, and the workflow ends. The kitchen never hears of it.
     */
    synchronized Decision paymentResult(PaymentResult result) {
        Workflow workflow = workflows.get(result.orderId());
        if (workflow == null) {
            return unknown(result.orderId());
        }
        if (workflow.state() != State.WAITING_FOR_PAYMENT) {
            return ignored(workflow); // a duplicate or late reply
        }
        if (result.approved()) {
            Workflow next = workflow.moveTo(State.WAITING_FOR_KITCHEN);
            workflows.put(next.orderId(), next);
            return advanced(workflow, next, List.of(
                    status(next, "PAID", "payment of " + result.amount() + " approved"),
                    new Send(MessagingConfig.PREPARE_ORDER_CHANNEL,
                            PrepareOrder.of(next.orderId(), next.items()),
                            MessagingConfig.ORDER_PREPARED_REPLY_TO)));
        }
        Workflow next = workflow.moveTo(State.DECLINED);
        workflows.put(next.orderId(), next);
        return advanced(workflow, next, List.of(
                status(next, "DECLINED", "payment declined: " + result.reason())));
    }

    /** Step 3. The kitchen replied: tell order-service READY. The workflow is complete. */
    synchronized Decision orderPrepared(OrderPrepared prepared) {
        Workflow workflow = workflows.get(prepared.orderId());
        if (workflow == null) {
            return unknown(prepared.orderId());
        }
        if (workflow.state() != State.WAITING_FOR_KITCHEN) {
            return ignored(workflow); // a duplicate, or a reply we never asked for
        }
        Workflow next = workflow.moveTo(State.COMPLETED);
        workflows.put(next.orderId(), next);
        return advanced(workflow, next, List.of(
                status(next, "READY", "ready for pickup, cooked by " + prepared.preparedBy())));
    }

    /**
     * Undo a step whose messages could not be sent (the broker was down, say). The listener then fails,
     * Spring retries it, and the retry must find the workflow where it was. Same idea as
     * {@code PaymentService} in payment-service forgetting an event id when publishing fails.
     */
    synchronized void rollBack(Decision decision) {
        if (decision.outcome() != Outcome.ADVANCED) {
            return;
        }
        if (decision.before() == null) {
            workflows.remove(decision.orderId());
        } else {
            workflows.computeIfPresent(decision.orderId(), (id, workflow) -> workflow.moveTo(decision.before()));
        }
    }

    synchronized Optional<Workflow> find(String orderId) {
        return Optional.ofNullable(workflows.get(orderId));
    }

    private static Send status(Workflow workflow, String status, String note) {
        return new Send(MessagingConfig.ORDER_STATUS_CHANNEL,
                OrderStatusChanged.of(workflow.orderId(), status, note), null);
    }

    private static Decision advanced(Workflow before, Workflow after, List<Send> sends) {
        return new Decision(Outcome.ADVANCED, after.orderId(), before == null ? null : before.state(),
                after.state(), sends);
    }

    private static Decision ignored(Workflow workflow) {
        return new Decision(Outcome.IGNORED, workflow.orderId(), workflow.state(), workflow.state(), List.of());
    }

    private static Decision unknown(String orderId) {
        return new Decision(Outcome.UNKNOWN_ORDER, orderId, null, null, List.of());
    }
}
