# Lab: building with events

In this lab you add an event, add a whole new service that reacts to it, watch the messages in
RabbitMQ, and then break things on purpose. It takes about 90 minutes.

**Before class** (it downloads dependencies, so do it on a good network):

```bash
./mvnw -q package -DskipTests
docker compose pull
```

Every step says what to type and what you should see. If something looks different, check
`docker compose logs <service>` first.

---

## Step 0: Start the system and look around (10 min)

```bash
./mvnw -q package -DskipTests
docker compose up -d --build --wait
docker compose ps
```

**You should see** five containers, all `healthy`.

Open <http://localhost:15672> (guest / guest) and go to **Queues**. Then place an order:

```bash
curl -i -X POST localhost:9001/orders -H 'Content-Type: application/json' \
  -d '{"customerName":"Asha","items":[{"name":"Masala dosa","quantity":2,"price":3.50}]}'
```

**You should see** `HTTP/1.1 202` and a `Location` header. Poll it a few times:

```bash
curl localhost:9001/orders/<id>
```

The status goes `PENDING`, `PAID`, `READY`. Now answer these from the UI:

1. How many queues are there, not counting the `.dlq` ones? (6)
2. Which queues got a copy of the OrderPlaced event? (Exchanges -> `canteen.events` -> Bindings:
   `payment-service.order-placed` and `notification-service.all-events`)
3. Why is there no queue for order-service's own OrderPlaced? (It publishes it; it does not consume it.)

---

## Step 1: Publish your first event from a REST endpoint (15 min)

The customer picks up the food. order-service gets a new endpoint, `POST /orders/{id}/pickup`, that
publishes an **OrderPickedUp** event with routing key `order.picked-up`.

**1a.** Create `order-service/src/main/java/com/example/canteen/order/events/OrderPickedUp.java`:

```java
package com.example.canteen.order.events;

import java.time.Instant;
import java.util.UUID;

/** Published when the customer collects the order. Routing key order.picked-up. */
public record OrderPickedUp(String eventId, String eventType, Instant occurredAt, String orderId) {

    public static final String TYPE = "OrderPickedUp";

    public static OrderPickedUp of(String orderId) {
        return new OrderPickedUp(UUID.randomUUID().toString(), TYPE, Instant.now(), orderId);
    }
}
```

**1b.** In order-service's `MessagingConfig.java`, next to `ORDER_PLACED`, add the routing key:

```java
static final String ORDER_PICKED_UP = "order.picked-up";
```

**1c.** In `OrderService.java`, add a method (and import `OrderPickedUp`):

```java
public void pickUp(String orderId) {
    amqp.convertAndSend(MessagingConfig.EXCHANGE, MessagingConfig.ORDER_PICKED_UP, OrderPickedUp.of(orderId));
}
```

**1d.** In `OrderController.java`, add the endpoint:

```java
@PostMapping("/{id}/pickup")
ResponseEntity<Void> pickUp(@PathVariable String id) {
    get(id); // 404 if the order does not exist
    orders.pickUp(id);
    return ResponseEntity.accepted().build();
}
```

**1e.** Rebuild and restart only order-service:

```bash
./mvnw -q -pl order-service package -DskipTests
docker compose up -d --build --wait order-service
```

**1f.** Try it. Place an order, wait until it is `READY`, then:

```bash
curl -i -X POST localhost:9001/orders/<id>/pickup
curl "localhost:9004/notifications?orderId=<id>"
```

**You should see** `202` and, in the notifications, a new line: `OrderPickedUp for order <id>.`

Think about it: you did not touch notification-service. Why did it get the new event? (Its queue is
bound with `#`, so it gets everything, and it reads events as a *tolerant reader*: unknown types and
fields are fine.)

---

## Step 2: A new service: your first queue, binding and @RabbitListener (30 min)

The canteen wants a **pickup screen** on the wall. It lists the orders that are ready, and removes an
order when it is picked up. You will write `pickup-screen-service` on port 9005. It listens to
`kitchen.order-ready` and `order.picked-up`.

**2a.** Create the folders:

```bash
mkdir -p pickup-screen-service/src/main/java/com/example/canteen/screen
mkdir -p pickup-screen-service/src/main/resources
```

**2b.** `pickup-screen-service/pom.xml`: copy `kitchen-service/pom.xml` and change `kitchen-service`
to `pickup-screen-service` (in `artifactId` and `name`).

**2c.** Add the module to the root `pom.xml`, inside `<modules>`:

```xml
<module>pickup-screen-service</module>
```

**2d.** `pickup-screen-service/src/main/java/com/example/canteen/screen/PickupScreenServiceApplication.java`:

```java
package com.example.canteen.screen;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class PickupScreenServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(PickupScreenServiceApplication.class, args);
    }
}
```

**2e.** `MessagingConfig.java`: copy `kitchen-service/src/main/java/com/example/canteen/kitchen/MessagingConfig.java`
into the `screen` folder. Change the `package` line to `com.example.canteen.screen`. Then replace the
routing keys, the queue name and `topology()` with this. **This is where you declare your queues and
bindings**: the consumer owns its queues.

```java
// Routing keys we listen to:
static final String ORDER_READY = "kitchen.order-ready";
static final String ORDER_PICKED_UP = "order.picked-up";

// Our own queues: <service>.<event>
static final String ORDER_READY_QUEUE = "pickup-screen-service.order-ready";
static final String ORDER_PICKED_UP_QUEUE = "pickup-screen-service.order-picked-up";

@Bean
Declarables topology() {
    TopicExchange events = new TopicExchange(EXCHANGE);
    DirectExchange deadLetters = new DirectExchange(DEAD_LETTER_EXCHANGE);

    List<Declarable> all = new ArrayList<>(List.of(events, deadLetters));
    all.addAll(queueWithDeadLetterQueue(ORDER_READY_QUEUE, ORDER_READY, events, deadLetters));
    all.addAll(queueWithDeadLetterQueue(ORDER_PICKED_UP_QUEUE, ORDER_PICKED_UP, events, deadLetters));
    return new Declarables(all);
}
```

**2f.** `ScreenEvent.java`, the only fields the screen needs from either event:

```java
package com.example.canteen.screen;

import java.time.Instant;

public record ScreenEvent(String eventId, String eventType, Instant occurredAt, String orderId) {
}
```

**2g.** `PickupScreen.java`. **These are your first `@RabbitListener`s.** Each one reads one queue;
the JSON becomes a `ScreenEvent` because that is the parameter type.

```java
package com.example.canteen.screen;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
class PickupScreen {

    private static final Logger log = LoggerFactory.getLogger(PickupScreen.class);

    private final Set<String> readyOrders = ConcurrentHashMap.newKeySet();

    @RabbitListener(queues = MessagingConfig.ORDER_READY_QUEUE)
    void onOrderReady(ScreenEvent event) {
        log.info("Showing order {} on the screen", event.orderId());
        readyOrders.add(event.orderId());
    }

    @RabbitListener(queues = MessagingConfig.ORDER_PICKED_UP_QUEUE)
    void onOrderPickedUp(ScreenEvent event) {
        log.info("Removing order {} from the screen", event.orderId());
        readyOrders.remove(event.orderId());
    }

    @GetMapping("/screen")
    List<String> readyForPickup() {
        return readyOrders.stream().sorted().toList();
    }
}
```

**2h.** `pickup-screen-service/src/main/resources/application.yml`: copy kitchen-service's file.
Change `port: 9003` to `9005` and the name to `pickup-screen-service`. Delete the `prefetch` lines and
the `kitchen:` block at the end.

**2i.** `pickup-screen-service/Dockerfile`: copy kitchen-service's. Change `kitchen-service.jar` to
`pickup-screen-service.jar` and `9003` to `9005`.

**2j.** In `docker-compose.yml`, add under `services:`:

```yaml
  pickup-screen-service:
    <<: *service
    build: ./pickup-screen-service
    ports:
      - "9005:9005"
    healthcheck:
      test: ["CMD-SHELL", "wget -qO- http://127.0.0.1:9005/actuator/health || exit 1"]
      interval: 5s
      timeout: 3s
      retries: 30
```

**2k.** Build and start:

```bash
./mvnw -q package -DskipTests
docker compose up -d --build --wait
```

**2l.** Try it. Place an order and wait until it is `READY`:

```bash
curl localhost:9005/screen          # ["<id>"]
curl -X POST localhost:9001/orders/<id>/pickup
curl localhost:9005/screen          # []
```

**This is the payoff of event-driven design.** You added a new consumer, and you changed **nothing** in
order-service, payment-service or kitchen-service. They do not know the screen exists. (You did change
order-service in step 1, but that was to add a new event, not to serve the screen.)

Question: orders that were already `READY` before you started the screen are not on it. Why? (Their
OrderReady was published before the screen's queue existed. Nothing was bound to keep a copy for it.)

---

## Step 3: Watch it in the UI (10 min)

1. **Queues.** There are two new queues and two new `.dlq` queues. **Exchanges -> canteen.events ->
   Bindings** now has 8 bindings.
2. Stop the screen and place two orders:

   ```bash
   docker compose stop pickup-screen-service
   ```

   **You should see** `pickup-screen-service.order-ready` count up to *Ready: 2* (after the orders are
   cooked; the UI refreshes every 5 s).
3. Start it again: `docker compose start pickup-screen-service`. The queue drains to 0 and
   `curl localhost:9005/screen` shows both orders.
4. Publish an event by hand. **Exchanges -> canteen.events -> Publish message**: routing key
   `kitchen.order-ready`, property `content_type` = `application/json`, payload
   `{"eventId":"hand-1","eventType":"OrderReady","orderId":"by-hand","preparedBy":"me"}`.
   **You should see** `by-hand` on the screen, a new notification, and a line in
   `docker compose logs order-service` saying it ignored an event for an unknown order. One message,
   three consumers, three different reactions.

---

## Step 4: Break it and read the dead-letter queue (15 min)

**4a.** Put a bug in `PickupScreen.onOrderReady`: replace the line `readyOrders.add(event.orderId());`
with

```java
throw new IllegalStateException("the screen is broken");
```

(Replace it, don't add it: Java refuses to compile a line that comes after a `throw`.)

Rebuild and restart the screen:

```bash
./mvnw -q -pl pickup-screen-service package -DskipTests
docker compose up -d --build --wait pickup-screen-service
docker compose logs -f pickup-screen-service
```

**4b.** In another terminal, place an order.

**You should see** `Showing order ... on the screen` three times, about 1 s and then 2 s apart. Those are
the retries (`application.yml`: `max-retries: 2`, `initial-interval: 1s`, `multiplier: 2`). Then a
warning `Retries exhausted` and a stack trace.

**4c.** In the UI open **Queues -> pickup-screen-service.order-ready.dlq -> Get messages -> Get
Message(s)**. **You should see** your OrderReady event. The `x-death` header says which queue rejected
it (`pickup-screen-service.order-ready`), why (`rejected`) and how often.

**4d.** Check the rest of the system: the order is still `READY` and the notification is there. One
broken consumer does not hurt the others. That is a big difference from a chain of REST calls.

**4e.** Compare with a poison message. Publish one without `orderId` by hand (Exchanges ->
canteen.events -> Publish message, routing key `order.placed`, `content_type` = `application/json`,
payload `{"eventId":"bad-1","eventType":"OrderPlaced","total":5.00}`).
`docker compose logs payment-service` shows **no** retries: the listener throws
`AmqpRejectAndDontRequeueException`, which skips them (see `doNotRetryMalformedMessages()` in
`MessagingConfig`). Retries are for problems that might go away; a broken message never gets better.

**4f.** Put `readyOrders.add(event.orderId());` back, rebuild, restart. The message is still in the DLQ. Getting it out again is
exercise 5.

---

## Exercises

### 1. A loyalty-service

Customers earn 1 point per full 10.00 of an order's total, but only when the order is `READY` (a
declined order earns nothing). Add `GET /points/{customerName}`. Do not change any other service.

Hint: OrderReady carries neither the customer nor the total. You could (a) add them to OrderReady
(you change the kitchen for the loyalty team), (b) call order-service over HTTP (you are coupled again,
and down when it is down), or (c) also listen to OrderPlaced and keep your own small copy of the data you
need. Which one, and why? Option (c) is called *event-carried state transfer*.

### 2. A transactional outbox in order-service

Today `OrderService.place` saves the order and then publishes. If RabbitMQ is down in between, the order
exists but OrderPlaced is lost: the dual-write problem (see the comment in the code). Fix it:

1. In `place`, do not publish. Add the event to an *outbox* instead. In a real service the outbox is a
   database table, written in the **same transaction** as the order.
2. Add a relay: a `@Scheduled(fixedDelay = 500)` method (and `@EnableScheduling`) that publishes unsent
   outbox entries and marks them sent.
3. Test it: `docker compose stop rabbitmq`, place an order (it still works), `docker compose start
   rabbitmq`, and watch the order complete.

Think: the relay crashes after publishing but before marking the entry sent. What happens next, and why
is that fine here? (It publishes again; our consumers are idempotent.) Stretch: use Postgres and
`@Transactional`, or read about transaction-log tailing (Debezium) in chapter 3.

### 3. A compensation: OrderCancelled

To save time, the kitchen should start cooking on **OrderPlaced**, while payment runs in parallel. Now a
PaymentDeclined can arrive after the kitchen started. There is no rollback across services: each step
already committed in its own service. A saga undoes work with a **compensating transaction**, a new
step that reverses the effect in business terms (a refund, not a delete).

1. Make kitchen-service listen to `order.placed` instead of `payment.approved`.
2. When order-service gets PaymentDeclined, it publishes **OrderCancelled** (`order.cancelled`).
3. The kitchen listens to `order.cancelled` and stops the ticket (or logs that the food is thrown away).
   notification-service already shows it.
4. What if OrderReady arrives after OrderCancelled? Update `Order.canMoveTo` and its test.

### 4. Publisher confirms and returns

Make order-service sure that the broker really got OrderPlaced:

```yaml
spring:
  rabbitmq:
    publisher-confirm-type: correlated
    publisher-returns: true
    template:
      mandatory: true
```

Publish with a `CorrelationData`, wait on `correlation.getFuture().get(5, TimeUnit.SECONDS)` and check
`ack()`. If `getReturned()` is not null, nobody was bound to that routing key. Try a misspelled routing
key, and try with RabbitMQ stopped. Then discuss: does this solve the dual-write problem from exercise 2?
(No. You now know that publishing failed, but the order is already saved.)

### 5. Replay the dead-letter queue

After fixing the screen bug from step 4, move the dead letters back to their queue.

- **With the UI:** enable the shovel plugin,
  `docker compose exec rabbitmq rabbitmq-plugins enable rabbitmq_shovel rabbitmq_shovel_management`,
  reload the UI, open the DLQ and use **Move messages** to `pickup-screen-service.order-ready`.
- **With code:** add `POST /admin/replay-dlq` to the screen. Loop over `rabbitTemplate.receive(dlq)`
  and `rabbitTemplate.send("", originalQueue, message)` until it returns `null` (the default exchange
  `""` routes straight to the queue with that name).

Think: what if the bug is not fixed yet? (The message bounces between the queue and the DLQ. Read the
`count` in the `x-death` header and stop after a few replays.)
