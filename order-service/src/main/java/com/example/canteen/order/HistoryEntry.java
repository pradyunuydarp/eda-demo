package com.example.canteen.order;

import java.time.Instant;

/** One line in an order's history: which event changed it, and when. Handy when you debug a saga. */
public record HistoryEntry(Instant at, String event, String eventId, String note) {
}
