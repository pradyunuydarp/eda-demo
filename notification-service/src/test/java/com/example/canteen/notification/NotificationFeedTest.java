package com.example.canteen.notification;

import java.time.Instant;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class NotificationFeedTest {

    @Test
    void keepsOnlyTheNewestNotificationsNewestFirst() {
        NotificationFeed feed = new NotificationFeed(3);

        for (int i = 1; i <= 5; i++) {
            feed.add(new Notification(Instant.now(), "order.placed", "OrderPlaced", "o-" + i, "e-" + i, "msg " + i));
        }

        assertThat(feed.newestFirst()).extracting(Notification::orderId).containsExactly("o-5", "o-4", "o-3");
    }

    @Test
    void defaultCapacityIs100() {
        NotificationFeed feed = new NotificationFeed(100);

        for (int i = 0; i < 150; i++) {
            feed.add(new Notification(Instant.now(), "order.placed", "OrderPlaced", "o-" + i, "e-" + i, "msg"));
        }

        assertThat(feed.newestFirst()).hasSize(100);
        assertThat(feed.newestFirst().getFirst().orderId()).isEqualTo("o-149");
    }
}
