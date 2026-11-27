package com.example.canteen.order;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * An order as order-service sees it. Immutable: every change returns a new {@code Order}.
 *
 * <p>In the EDA lecture's event model (README, section 2) this is the <b>object</b>; {@code status} is its
 * <b>state</b>; events move it from state to state. {@code topology} says which event-handling topology
 * runs it: broker (default) or mediator.
 */
public record Order(
        String id,
        String customerName,
        List<OrderItem> items,
        BigDecimal total,
        OrderStatus status,
        Topology topology,
        Instant createdAt,
        List<HistoryEntry> history) {

    public Order {
        items = List.copyOf(items);
        history = List.copyOf(history);
    }

    static Order place(String customerName, List<OrderItem> items, Topology topology) {
        BigDecimal total = items.stream().map(OrderItem::subtotal).reduce(BigDecimal.ZERO, BigDecimal::add);
        return new Order(UUID.randomUUID().toString(), customerName, items, total,
                OrderStatus.PENDING, topology, Instant.now(), List.of());
    }

    /**
     * May an event move this order to {@code next}?
     *
     * <p>Events come from different queues, so they can arrive late, twice, or out of order.
     * The rule is simple: an order only moves forward. Anything else is a duplicate or a stale
     * event and is ignored. That makes the consumer idempotent without remembering event ids.
     *
     * <p>OrderReady may overtake PaymentApproved (two queues, two consumers). The kitchen only cooks
     * paid orders, so READY is accepted straight from PENDING, and the late PaymentApproved is then ignored.
     */
    boolean canMoveTo(OrderStatus next) {
        return switch (next) {
            case PAID, DECLINED -> status == OrderStatus.PENDING;
            case READY -> status == OrderStatus.PENDING || status == OrderStatus.PAID;
            case PENDING -> false;
        };
    }

    Order moveTo(OrderStatus next, HistoryEntry entry) {
        return new Order(id, customerName, items, total, next, topology, createdAt, append(entry));
    }

    Order withHistory(HistoryEntry entry) {
        return new Order(id, customerName, items, total, status, topology, createdAt, append(entry));
    }

    private List<HistoryEntry> append(HistoryEntry entry) {
        List<HistoryEntry> copy = new ArrayList<>(history);
        copy.add(entry);
        return copy;
    }
}
