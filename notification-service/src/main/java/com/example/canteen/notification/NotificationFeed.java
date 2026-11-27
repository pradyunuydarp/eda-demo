package com.example.canteen.notification;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/** The last {@code capacity} notifications, newest first. In memory only. */
@Component
public class NotificationFeed {

    private final int capacity;
    private final Deque<Notification> newestFirst = new ArrayDeque<>();

    public NotificationFeed(@Value("${notifications.capacity:100}") int capacity) {
        this.capacity = capacity;
    }

    public synchronized void add(Notification notification) {
        newestFirst.addFirst(notification);
        while (newestFirst.size() > capacity) {
            newestFirst.removeLast();
        }
    }

    public synchronized List<Notification> newestFirst() {
        return List.copyOf(newestFirst);
    }
}
