package com.example.canteen.mediator;

import com.example.canteen.mediator.OrderWorkflows.Decision;
import com.example.canteen.mediator.OrderWorkflows.Send;
import com.example.canteen.mediator.events.OrderPlaced;
import com.example.canteen.mediator.events.OrderPrepared;
import com.example.canteen.mediator.events.PaymentResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.AmqpTemplate;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

/**
 * The <b>event mediator</b> of the mediator topology. It owns the order flow: it is the only place that
 * knows the steps (charge, then cook, then report) and their order.
 *
 * <p>It reads three queues: its <b>event queue</b> ({@code order-mediator.order-placed}, the initial event)
 * and two reply queues (the outcome of each step). For every message it asks {@link OrderWorkflows} what to
 * do, then sends the next message(s) to the processors' <b>event channels</b> on {@code canteen.mediator}.
 * The processors (payment-service, kitchen-service) do one job each and reply. They never talk to each
 * other, never publish business events, and do not know which step comes next.
 *
 * <p>Compare with the broker topology (the default flow): there nobody knows the whole flow; each service
 * reacts to an event and publishes the next one (event chaining). Richardson calls this one an
 * orchestration-based saga and that one a choreography-based saga.
 *
 * <p>SEA roles: each listener method is an action, invoked by one event, that fires the next event(s) by
 * sending them. It never calls another action directly.
 *
 * <p>Run one instance only: the workflow state is in this process's memory.
 */
@Component
class OrderMediator {

    private static final Logger log = LoggerFactory.getLogger(OrderMediator.class);

    private final OrderWorkflows workflows;
    private final AmqpTemplate amqp;

    OrderMediator(OrderWorkflows workflows, AmqpTemplate amqp) {
        this.workflows = workflows;
        this.amqp = amqp;
    }

    /**
     * SEA action: invoked by event ORDER_PLACED on our event queue. Fires CHARGE_PAYMENT.
     * Never calls another action: it sends to payment-service's channel; it does not call payment-service.
     */
    @RabbitListener(queues = MessagingConfig.EVENT_QUEUE)
    void onOrderPlaced(OrderPlaced event) {
        requireEnvelope(event.eventId(), event.orderId(), event);
        if (event.total() == null || event.items() == null || event.items().isEmpty()) {
            throw new AmqpRejectAndDontRequeueException("Malformed OrderPlaced (needs total and items): " + event);
        }
        carryOut("OrderPlaced (total " + event.total() + ")", workflows.start(event));
    }

    /**
     * SEA action: invoked by event PAYMENT_RESULT. Fires ORDER_STATUS_CHANGED(PAID) and PREPARE_ORDER, or
     * only ORDER_STATUS_CHANGED(DECLINED). Never calls another action.
     */
    @RabbitListener(queues = MessagingConfig.PAYMENT_RESULT_QUEUE)
    void onPaymentResult(PaymentResult result) {
        requireEnvelope(result.eventId(), result.orderId(), result);
        if (result.approved() == null) {
            throw new AmqpRejectAndDontRequeueException("Malformed PaymentResult (needs approved): " + result);
        }
        String what = result.approved() ? "approved" : "declined, " + result.reason();
        carryOut("PaymentResult (" + what + ")", workflows.paymentResult(result));
    }

    /**
     * SEA action: invoked by event ORDER_PREPARED. Fires ORDER_STATUS_CHANGED(READY). Never calls another
     * action.
     */
    @RabbitListener(queues = MessagingConfig.ORDER_PREPARED_QUEUE)
    void onOrderPrepared(OrderPrepared prepared) {
        requireEnvelope(prepared.eventId(), prepared.orderId(), prepared);
        carryOut("OrderPrepared (cooked by " + prepared.preparedBy() + ")", workflows.orderPrepared(prepared));
    }

    /**
     * Log the step and send what the workflow decided. Every log line starts with "[order id]", so
     * {@code docker compose logs order-mediator | grep <id>} prints the whole story of one order.
     */
    private void carryOut(String received, Decision decision) {
        String id = decision.orderId();
        switch (decision.outcome()) {
            case ADVANCED -> log.info("[order {}] got {}: {} -> {}", id, received,
                    decision.before() == null ? "START" : decision.before(), decision.after());
            case IGNORED -> log.info("[order {}] got {}: already {}, ignored (duplicate or late)",
                    id, received, decision.before());
            case UNKNOWN_ORDER -> log.warn("[order {}] got {} for an order we have no workflow for: ignored",
                    id, received);
        }
        try {
            for (Send send : decision.sends()) {
                if (send.replyTo() == null) {
                    amqp.convertAndSend(MessagingConfig.MEDIATOR_EXCHANGE, send.channel(), send.message());
                    log.info("[order {}] sent {} to {}", id, send.describe(), send.channel());
                } else {
                    // The reply_to property is the return address: "reply to canteen.mediator/<our reply queue>".
                    amqp.convertAndSend(MessagingConfig.MEDIATOR_EXCHANGE, send.channel(), send.message(), message -> {
                        message.getMessageProperties().setReplyTo(send.replyTo());
                        return message;
                    });
                    log.info("[order {}] sent {} to {} (reply to {})", id, send.describe(), send.channel(),
                            send.replyTo());
                }
            }
        } catch (RuntimeException e) {
            workflows.rollBack(decision); // so that Spring's retry finds the workflow where it was
            throw e;
        }
    }

    /** A message without an id or order id can never be processed. Retrying won't help: send it to the DLQ. */
    private static void requireEnvelope(String eventId, String orderId, Object message) {
        if (eventId == null || eventId.isBlank() || orderId == null || orderId.isBlank()) {
            throw new AmqpRejectAndDontRequeueException("Malformed message (needs eventId and orderId): " + message);
        }
    }
}
