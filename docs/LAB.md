# Lab: building with events

In this lab you start with one queue and one handler, add an event, add a whole new service that
reacts to it, watch the messages in RabbitMQ, break things on purpose, and then run the same order
through an event mediator. It takes about two hours. The steps follow the EDA lecture: step W is its
first example (queue model), steps 1 to 4 are the broker topology, step 5 is the mediator topology.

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

**You should see** six containers, all `healthy`: RabbitMQ, four services and `order-mediator`.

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

1. How many queues are bound to `canteen.events`? (6: Exchanges -> `canteen.events` -> Bindings)
2. Which queues got a copy of the OrderPlaced event? (Exchanges -> `canteen.events` -> Bindings:
   `payment-service.order-placed` and `notification-service.all-events`)
3. Why is there no queue for order-service's own OrderPlaced? (It publishes it; it does not consume it.)
4. There is a second exchange, `canteen.mediator`, with six more queues. They belong to the mediator
   topology. Leave them alone until step 5.

---

## Step W: Warm-up: one queue, one handler (15 min)

The EDA lecture starts with an Internet-banking example: a user asks for an annual statement by e-mail.
The work is slow (read the request, run a query, make a PDF, send the e-mail), so the request becomes an
event in a queue, `annual-statement`, and one handler, `sendStatement()`, does the work later. The user
does not wait. Build exactly that. It lives in notification-service, because sending things to people is
its job.

**W1.** Create `notification-service/src/main/java/com/example/canteen/notification/StatementRequest.java`:

```java
package com.example.canteen.notification;

/** "Please e-mail me my statement for this year." */
public record StatementRequest(String requestId, String customerName, int year) {
}
```

**W2.** In notification-service's `MessagingConfig.java`, just above `topology()`, add the queue:

```java
static final String STATEMENT_QUEUE = "annual-statement";

@Bean
Queue annualStatementQueue() {
    return QueueBuilder.durable(STATEMENT_QUEUE).build();
}
```

No exchange and no binding: RabbitMQ's **default exchange** delivers a message to the queue whose name
equals the routing key. This is the lecture's queue model at its simplest.

**W3.** Create `StatementHandler.java` in the same folder. This is the handler (the lecture's
*queueProcessor*):

```java
package com.example.canteen.notification;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

/** The handler for the annual-statement queue. Spring's listener container calls it for each message. */
@Component
class StatementHandler {

    private static final Logger log = LoggerFactory.getLogger(StatementHandler.class);

    @RabbitListener(queues = MessagingConfig.STATEMENT_QUEUE)
    void sendStatement(StatementRequest request) throws InterruptedException {
        String id = request.requestId();
        log.info("[{}] 1/4 read the request: {} wants the {} statement", id, request.customerName(), request.year());
        Thread.sleep(1000); // pretend: SELECT ... FROM orders WHERE customer = ? AND year = ?
        log.info("[{}] 2/4 ran the query", id);
        Thread.sleep(1000); // pretend: build a PDF from the rows
        log.info("[{}] 3/4 saved the result as a PDF", id);
        Thread.sleep(1000); // pretend: send the e-mail
        log.info("[{}] 4/4 e-mailed the PDF to {}", id, request.customerName());
    }
}
```

**W4.** Rebuild and restart notification-service, and follow its log:

```bash
./mvnw -q -pl notification-service package -DskipTests
docker compose up -d --build --wait notification-service
docker compose logs -f notification-service
```

**W5.** In another terminal, fire a request. The requester is `curl`, talking to RabbitMQ's HTTP API
(`amq.default` is the default exchange's name there):

```bash
curl -u guest:guest -H 'Content-Type: application/json' \
  -X POST http://localhost:15672/api/exchanges/%2F/amq.default/publish \
  -d '{"routing_key":"annual-statement","properties":{"content_type":"application/json"},"payload_encoding":"string",
       "payload":"{\"requestId\":\"r-1\",\"customerName\":\"Asha\",\"year\":2025}"}'
```

**You should see** `{"routed":true}` at once, and then the four steps in the log over about 3 seconds.

**W6.** Now the handler is down: `docker compose stop notification-service`. Fire three requests
(change `r-1` to `r-2`, `r-3`, `r-4`). Each still answers `{"routed":true}`. In the UI, **Queues ->
annual-statement** shows *Ready: 3*. Start it again (`docker compose start notification-service`) and
watch it work through all three, one after the other.

Questions:

1. What did `curl` wait for? (Only for RabbitMQ to take the message. Not for the PDF. "Fire and forget".)
2. You wrote no loop that reads the queue. Who takes messages out and calls `sendStatement`? (Spring's
   listener container, `SimpleMessageListenerContainer`: the lecture's *queueManager*.)
3. The requester was `curl`, the handler is Java. What do they share? (Only the queue name and the
   JSON. That is the lecture's "heterogeneous environments".)
4. What happens if you fire a request before the queue exists? (Try a wrong routing key: the answer is
   `{"routed":false}` and the message is gone. Consumers declare their queues; start them first.)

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
routing keys, the queue names (also the two mediator ones, `MEDIATOR_EXCHANGE` and `PREPARE_ORDER_QUEUE`)
and `topology()` with this. You can delete `channelWithDeadLetterQueue` too: the screen has no mediator
channel. **This is where you declare your queues and bindings**: the consumer owns its queues.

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

## Step 5: The same order, run by an event mediator (20 min)

Steps 1 to 4 used the **broker topology**: no service knows the whole flow; each one reacts to an event
and publishes the next. Now run the same order through the **mediator topology**: one central event
mediator, `order-mediator`, knows the steps and sends one request per step (README, section 3.1).

**5a.** Send a mediated order and read the mediator's log:

```bash
curl -i -X POST 'localhost:9001/orders?topology=mediator' -H 'Content-Type: application/json' \
  -d '{"customerName":"Farah","items":[{"name":"Pongal","quantity":2,"price":3.50}]}'
docker compose logs order-mediator | grep <id>
```

**You should see** seven lines: `got OrderPlaced`, `sent ChargePayment`, `got PaymentResult`,
`sent OrderStatusChanged(PAID)`, `sent PrepareOrder`, `got OrderPrepared`, `sent OrderStatusChanged(READY)`.
`curl localhost:9001/orders/<id>` says `"topology":"MEDIATOR"` and `READY`.

Now try `curl "localhost:9004/notifications?orderId=<id>"`. **You should see** `[]`. Why? (In this
topology payment-service and the kitchen reply only to the mediator. Nothing is published on
`canteen.events`, so notification-service, bound to `#` there, hears nothing.)

**5b.** Look at the channels in the UI:

1. **Exchanges -> canteen.mediator.** Type `direct`. Six bindings, and each routing key is the name of
   the one queue it goes to. These are point-to-point channels: the lecture's queue model.
2. **Queues.** Find the mediator's **event queue** `order-mediator.order-placed`, the **event channels**
   `payment-service.charge-payment`, `kitchen-service.prepare-order` and `order-service.order-status`, and
   the mediator's two reply queues `order-mediator.payment-result` and `order-mediator.order-prepared`.
   Each has one consumer.

**5c.** Stop the kitchen and see where the mediated flow waits:

```bash
docker compose stop kitchen-service
curl -i -X POST 'localhost:9001/orders?topology=mediator' -H 'Content-Type: application/json' \
  -d '{"customerName":"Gita","items":[{"name":"Upma","quantity":1,"price":2.50}]}'
docker compose logs order-mediator | grep <id>
```

**You should see** the order stop at `PAID`. The mediator's last line is `sent PrepareOrder to
kitchen-service.prepare-order`, and its workflow is `WAITING_FOR_KITCHEN`. In the UI,
`kitchen-service.prepare-order` has *Ready: 1*. Open it, **Get messages** (Ack mode "Nack message requeue
true", so it stays): the payload carries the items, and the `reply_to` property says where the kitchen
must answer: `canteen.mediator/order-mediator.order-prepared`.

Start the kitchen again (`docker compose start kitchen-service`). The order becomes `READY`.

Questions:

1. While the kitchen was down, where was the state of this order? (In three places: order-service said
   `PAID`, the mediator's workflow said `WAITING_FOR_KITCHEN`, and the ticket waited in the kitchen's
   queue.)
2. In the broker topology (step 4b), who would notice that the kitchen never answers? And here? (There:
   nobody; no one knows the whole flow. Here: the mediator knows it is waiting, so it is the natural place
   for a timeout. This one has none yet.)
3. Repeat 5c, but restart the mediator while the kitchen is down (`docker compose restart order-mediator`),
   then start the kitchen. What happens, and why? (The mediator kept its workflows in memory and lost
   them. It logs `got OrderPrepared ... for an order we have no workflow for: ignored`, and the order stays
   `PAID` forever. A real mediator stores its workflow state in its own database.)
4. Which services did you have to change to add the mediator? Which would you change to add a new step?
   (Payment, kitchen and order-service each got a channel; a new step means changing the mediator. In the
   broker topology a new subscriber changes nobody: compare step 2.)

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

### 6. Model the exam evaluation with the broker topology

The EDA lecture designs an online exam evaluation system (OAES) with the **mediator** topology: an "evaluate
exam" mediator puts each paper on a paper queue; an "evaluate paper" mediator sends each answer to an MCQ,
true/false or descriptive evaluator; evaluated papers go on to a mark sheet, and mark sheets to a rank
list. Messages carry only ids; the processors share a database. The lecture ends with an open question:
how would you model it with the **broker** topology?

Answer it on paper (or in a small design doc), using this repo as the model:

1. List the events, in the lecture's style (`EXAM_SUBMITTED`, ...), with a record name and a routing key
   for each (`exam.submitted`, ...).
2. Draw one topic exchange and the queues: which processor subscribes to which routing keys? Where do
   you use `*` or `#`?
3. Show the event chain from "exam submitted" to "rank list published". No processor may call another,
   and there is no mediator.
4. The hard part: without a mediator, who knows that **all** answers of a paper are evaluated, or that
   **all** papers of an exam have a mark sheet? What state does that processor keep, and what must each
   event carry?
5. Make it safe: what happens if an "answer evaluated" event arrives twice? Which processors can run as
   several competing instances?
6. Compare with the lecture's mediator design: what got easier, what got harder? Where does the state
   live in each?

Bonus: build the first two steps as new services in this repo.

### 7. Tell the customer in the mediator topology

Step 5a showed that mediated orders never reach notification-service. Fix that in two ways, and compare:

- **(a) A new step in the mediator.** notification-service declares a channel
  `notification-service.notify` on `canteen.mediator`. The mediator sends a `Notify` request at each
  status change (`OrderWorkflows` decides, `OrderMediator` sends). Queue model.
- **(b) The mediator publishes its outcome.** At each status change the mediator also publishes an
  `OrderStatusChanged` event on `canteen.events` (routing key `mediator.order-status-changed`).
  notification-service needs **no change**: its `#` queue gets it, and its tolerant reader prints
  `OrderStatusChanged for order ...`. That is a mediator using the topic model.

Which services did you change in (a), in (b), and in the broker topology's step 2? Which design would you
pick if three more teams want to know about status changes next month?

