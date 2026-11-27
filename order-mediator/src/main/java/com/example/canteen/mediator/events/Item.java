package com.example.canteen.mediator.events;

/** One line of an order, as far as the kitchen cares: what to cook and how many. Prices stay out. */
public record Item(String name, int quantity) {
}
