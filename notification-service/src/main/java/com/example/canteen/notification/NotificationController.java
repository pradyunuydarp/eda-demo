package com.example.canteen.notification;

import java.util.List;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
class NotificationController {

    private final NotificationFeed feed;

    NotificationController(NotificationFeed feed) {
        this.feed = feed;
    }

    /** Newest first. {@code ?orderId=...} shows the notifications of one order. */
    @GetMapping("/notifications")
    List<Notification> notifications(@RequestParam(required = false) String orderId) {
        List<Notification> all = feed.newestFirst();
        return orderId == null ? all : all.stream().filter(n -> orderId.equals(n.orderId())).toList();
    }
}
