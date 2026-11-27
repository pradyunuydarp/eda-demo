package com.example.canteen.order;

import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

import com.example.canteen.order.events.OrderPlaced;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.amqp.core.AmqpTemplate;
import org.springframework.stereotype.Service;

/**
 * Stores orders and moves them through their life cycle.
 *
 * <p>order-service starts the saga (it publishes OrderPlaced) and then only reacts to events.
 * Nobody calls it to say "this order is paid"; it finds out by listening. That is choreography.
 */
@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    /** In-memory store, fine for a demo. A real service would own its own database. */
    private final Map<String, Order> orders = new ConcurrentHashMap<>();
    private final AmqpTemplate amqp;

    public OrderService(AmqpTemplate amqp) {
        this.amqp = amqp;
    }

    public Order place(String customerName, List<OrderItem> items) {
        Order order = Order.place(customerName, items);
        OrderPlaced event = OrderPlaced.of(order.id(), customerName,
                items.stream().map(i -> new OrderPlaced.Item(i.name(), i.quantity(), i.price())).toList(),
                order.total());
        order = order.withHistory(new HistoryEntry(event.occurredAt(), OrderPlaced.TYPE, event.eventId(),
                "order received, waiting for payment"));

        // Save first, then publish. If we published first, PaymentApproved could arrive before the
        // order exists here. But these two steps are not atomic: if the broker is down, the order is
        // saved and the event is lost (the "dual write" problem). The fix is a Transactional Outbox;
        // see the README and docs/LAB.md.
        orders.put(order.id(), order);
        amqp.convertAndSend(MessagingConfig.EXCHANGE, MessagingConfig.ORDER_PLACED, event);
        log.info("Order {} placed by {}, total {} -> published {} {}",
                order.id(), customerName, order.total(), OrderPlaced.TYPE, event.eventId());
        return order;
    }

    public Optional<Order> find(String id) {
        return Optional.ofNullable(orders.get(id));
    }

    public List<Order> findAll() {
        return orders.values().stream().sorted(Comparator.comparing(Order::createdAt)).toList();
    }

    /** What happened when we applied an event. */
    enum Outcome { APPLIED, IGNORED, UNKNOWN_ORDER }

    /**
     * Apply an event that wants to move order {@code orderId} to status {@code next}.
     * Duplicates and stale events are ignored (see {@link Order#canMoveTo}).
     */
    Outcome apply(String orderId, OrderStatus next, String eventType, String eventId,
                  Instant occurredAt, String note) {
        HistoryEntry entry = new HistoryEntry(occurredAt != null ? occurredAt : Instant.now(),
                eventType, eventId, note);
        AtomicReference<Outcome> outcome = new AtomicReference<>(Outcome.UNKNOWN_ORDER);
        AtomicReference<OrderStatus> before = new AtomicReference<>();

        // computeIfPresent runs atomically per order, so two listeners can't race on the same order.
        orders.computeIfPresent(orderId, (id, order) -> {
            before.set(order.status());
            if (!order.canMoveTo(next)) {
                outcome.set(Outcome.IGNORED);
                return order;
            }
            outcome.set(Outcome.APPLIED);
            return order.moveTo(next, entry);
        });

        switch (outcome.get()) {
            case APPLIED -> log.info("Order {}: {} -> {} ({} {})", orderId, before.get(), next, eventType, eventId);
            case IGNORED -> log.info("Order {} is already {}: ignoring {} {} (duplicate or out of order)",
                    orderId, before.get(), eventType, eventId);
            case UNKNOWN_ORDER -> log.warn("Ignoring {} {} for unknown order {}", eventType, eventId, orderId);
        }
        return outcome.get();
    }
}
