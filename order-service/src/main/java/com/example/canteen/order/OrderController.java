package com.example.canteen.order;

import java.math.BigDecimal;
import java.net.URI;
import java.util.List;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

@RestController
@RequestMapping("/orders")
class OrderController {

    record PlaceOrderRequest(String customerName, List<OrderItem> items) {
    }

    private final OrderService orders;

    OrderController(OrderService orders) {
        this.orders = orders;
    }

    /**
     * Place an order. Returns <b>202 Accepted</b>, not 201 Created: the order is stored, but payment and
     * cooking happen later, asynchronously. The client follows the Location header and polls
     * {@code GET /orders/{id}} until the status changes. That is eventual consistency, and it is the
     * EDA lecture's "fire and forget": the requester does not wait for the processors.
     *
     * <p>{@code ?topology=mediator} runs the order through the event mediator instead of the default
     * broker topology (README, section 3).
     */
    @PostMapping
    ResponseEntity<Order> place(@RequestBody PlaceOrderRequest request,
                                @RequestParam(defaultValue = "broker") String topology) {
        validate(request);
        Order order = orders.place(request.customerName(), request.items(), parseTopology(topology));
        // fromCurrentRequestUri() drops the query string, so the Location is /orders/{id} in both topologies.
        URI location = ServletUriComponentsBuilder.fromCurrentRequestUri()
                .path("/{id}").buildAndExpand(order.id()).toUri();
        return ResponseEntity.accepted().location(location).body(order);
    }

    @GetMapping("/{id}")
    Order get(@PathVariable String id) {
        return orders.find(id).orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "No order " + id));
    }

    @GetMapping
    List<Order> list() {
        return orders.findAll();
    }

    private static void validate(PlaceOrderRequest request) {
        if (request.customerName() == null || request.customerName().isBlank()) {
            throw badRequest("customerName is required");
        }
        if (request.items() == null || request.items().isEmpty()) {
            throw badRequest("at least one item is required");
        }
        for (OrderItem item : request.items()) {
            if (item == null || item.name() == null || item.name().isBlank() || item.quantity() < 1
                    || item.price() == null || item.price().compareTo(BigDecimal.ZERO) < 0) {
                throw badRequest("each item needs a name, quantity >= 1 and price >= 0");
            }
        }
    }

    private static Topology parseTopology(String topology) {
        try {
            return Topology.parse(topology);
        } catch (IllegalArgumentException e) {
            throw badRequest(e.getMessage());
        }
    }

    private static ResponseStatusException badRequest(String reason) {
        return new ResponseStatusException(HttpStatus.BAD_REQUEST, reason);
    }
}
