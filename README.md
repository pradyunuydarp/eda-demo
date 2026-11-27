# Canteen EDA: event-driven microservices with RabbitMQ

A small, working example of an **event-driven architecture** in Java. Four Spring Boot services run a
campus canteen. They never call each other. They only publish and consume **events** through
**RabbitMQ**.

It is a teaching boilerplate for a software architecture course that uses Chris Richardson,
*Microservices Patterns* (Manning, 2018): asynchronous messaging (ch. 3), sagas (ch. 4) and domain
events (ch. 5). A companion project,
[microservices-demo](https://github.com/pradyunuydarp/microservices-demo), builds the same
canteen with synchronous REST calls, so you can compare the two styles.

What you can see and try here:

- publish an event, consume it, and fan it out to many consumers
- competing consumers: several instances share one queue
- durable queues that keep messages while a consumer is down
- retries with backoff, and a dead-letter queue for messages that cannot be processed
- an idempotent consumer that ignores duplicates
- eventual consistency: the API answers `202 Accepted` and the client polls

## The system

| Service | Port | Consumes | Publishes |
|---|---|---|---|
| `order-service` | 9001 (HTTP) | PaymentApproved, PaymentDeclined, OrderReady | OrderPlaced |
| `payment-service` | none | OrderPlaced | PaymentApproved or PaymentDeclined |
| `kitchen-service` | none, scalable | PaymentApproved | OrderReady |
| `notification-service` | 9004 (HTTP) | every event (`#`) | nothing |

The rules of the canteen:

- An order is paid by campus card. A total up to and including **100.00** is approved. Above that it is
  declined ("over the campus card limit").
- The kitchen cooks paid orders only. Each ticket takes 2 to 3 seconds.
- The notification service tells the customer what happened, and keeps the last 100 messages.

### Exchange, queues and services

There is one **topic exchange**, `canteen.events`. A publisher sends an event to it with a routing key.
Each consumer has its **own queue**, bound to the routing keys it wants.

```mermaid
flowchart LR
    client([client]) -- "POST /orders" --> order

    order[order-service] -- order.placed --> ex
    payment[payment-service] -- "payment.approved<br/>payment.declined" --> ex
    kitchen["kitchen-service<br/>(1..N instances)"] -- kitchen.order-ready --> ex

    ex{{"canteen.events<br/>(topic exchange)"}}

    ex -- order.placed --> q1[["payment-service.order-placed"]] --> payment
    ex -- payment.approved --> q2[["kitchen-service.payment-approved"]] --> kitchen
    ex -- payment.approved --> q3[["order-service.payment-approved"]] --> order
    ex -- payment.declined --> q4[["order-service.payment-declined"]] --> order
    ex -- kitchen.order-ready --> q5[["order-service.order-ready"]] --> order
    ex -- "# (everything)" --> q6[["notification-service.all-events"]] --> notification[notification-service]

    q1 -. "rejected" .-> dlx{{"canteen.dlx"}} -.-> dlq[["payment-service.order-placed.dlq"]]
```

Every queue has a dead-letter queue (`<queue>.dlq`). The picture shows only one to keep it readable.

### The saga

Placing an order starts a **choreography-based saga**: there is no central coordinator. Each service
reacts to an event and publishes the next one.

```mermaid
sequenceDiagram
    actor C as Client
    participant O as order-service
    participant X as canteen.events
    participant P as payment-service
    participant K as kitchen-service
    participant N as notification-service

    C->>O: POST /orders
    O->>O: save order as PENDING
    O-)X: OrderPlaced
    O-->>C: 202 Accepted, Location: /orders/{id}
    X-)P: OrderPlaced
    X-)N: OrderPlaced
    alt total <= 100.00
        P-)X: PaymentApproved
        X-)O: PaymentApproved (order is PAID)
        X-)N: PaymentApproved
        X-)K: PaymentApproved
        K->>K: cook for 2-3 s
        K-)X: OrderReady
        X-)O: OrderReady (order is READY)
        X-)N: OrderReady
    else total > 100.00
        P-)X: PaymentDeclined
        X-)O: PaymentDeclined (order is DECLINED)
        X-)N: PaymentDeclined
    end
    C->>O: GET /orders/{id} (poll until READY or DECLINED)
```

## Prerequisites

- JDK 21 (any distribution). You do not need Maven: use the wrapper `./mvnw` (`mvnw.cmd` on Windows).
- Docker with Compose v2 (`docker compose ...`).
- `curl` and `bash` for the demo script. On Windows use Git Bash or WSL.

## Run it

```bash
./mvnw -q package -DskipTests          # build the four jars
docker compose up -d --build --wait    # start RabbitMQ and the services, wait until healthy
scripts/demo.sh                        # walk through the six lessons; ends with PASS
```

Stop everything with `docker compose down -v` (`-v` also deletes RabbitMQ's data).

Run the tests with `./mvnw verify`. They need no Docker. One integration test uses a real RabbitMQ via
Testcontainers; it runs when Docker is available and is skipped when it is not.

The Dockerfiles copy the jar you built. There is no Maven inside the images on purpose: the build is
faster, the Dockerfile is 10 lines, and you already have a JDK.

If you like `make`: `make build`, `make up`, `make demo`, `make test`, `make down`, `make logs`.
Each one runs exactly the command above.

Try the API by hand with [`requests.http`](requests.http) (VS Code REST Client or IntelliJ), or:

```bash
curl -i -X POST localhost:9001/orders -H 'Content-Type: application/json' \
  -d '{"customerName":"Asha","items":[{"name":"Masala dosa","quantity":2,"price":3.50}]}'
curl localhost:9001/orders/<id from the Location header>
curl localhost:9004/notifications
```

## The RabbitMQ management UI

Open <http://localhost:15672> and log in with **guest / guest**. This is RabbitMQ's default for local
development only; never use it on a real server.

What to look at:

- **Exchanges -> canteen.events -> Bindings.** Six bindings, one per queue. This is the whole routing table.
- **Queues.** Six queues and six `.dlq` queues. Watch *Ready* (waiting), *Unacked* (being processed)
  and the message rates while the demo runs.
- **Queues -> kitchen-service.payment-approved -> Consumers.** One consumer per kitchen instance.
  Scale the kitchen and watch the number change.
- **Queues -> payment-service.order-placed.dlq -> Get messages.** The dead letters. The `x-death`
  header says which queue rejected the message and why.
- **Connections / Channels.** One connection per running service instance, named after the service
  (see `connectionName()` in `MessagingConfig`). Three kitchen instances: three connections.
- **Exchanges -> canteen.events -> Publish message.** Publish an event by hand
  (set the property `content_type` = `application/json`).

The UI refreshes its numbers every 5 seconds, so give it a moment.

## The six lessons

`scripts/demo.sh` runs all of them and checks the result. Here is what each one shows.

### 1. Happy path and eventual consistency

```bash
curl -i -X POST localhost:9001/orders -H 'Content-Type: application/json' \
  -d '{"customerName":"Asha","items":[{"name":"Masala dosa","quantity":2,"price":3.50}]}'
```

The answer is `202 Accepted`, not `201 Created`. The order is saved as `PENDING`, but nothing else has
happened yet. Poll `GET /orders/{id}`: after a moment it is `PAID`, a few seconds later `READY`. The
`history` field lists the events that moved it. That is **eventual consistency**: the system gets to
the right state, just not instantly.

`GET localhost:9004/notifications?orderId={id}` shows OrderPlaced, PaymentApproved and OrderReady.
notification-service got its own copy of each event, through its own queue. That is
**publish-subscribe**: one event, many independent consumers.

### 2. A branch in the saga

Order 20 thalis at 6.00 (total 120.00). payment-service publishes PaymentDeclined, the order ends
`DECLINED`, and the kitchen never hears about it, because it only listens to `payment.approved`.
No service told the kitchen "don't cook"; it simply never got the event.

### 3. Temporal decoupling

```bash
docker compose stop kitchen-service
# place 3 orders: they become PAID, then stop there
curl -u guest:guest http://localhost:15672/api/queues/%2F/kitchen-service.payment-approved
# ... "messages":3 ...
docker compose start kitchen-service
# all 3 become READY
```

order-service and payment-service keep working while the kitchen is down. The PaymentApproved events
wait in the kitchen's **durable** queue. When the kitchen comes back it works through them. With
synchronous REST calls, payment would have failed or blocked instead.

### 4. Competing consumers

```bash
docker compose up -d --wait --scale kitchen-service=3 kitchen-service
# place 6 orders
docker compose logs kitchen-service | grep "is ready"
docker compose up -d --wait --scale kitchen-service=1 kitchen-service
```

Three kitchen instances read from **one** queue. RabbitMQ gives each message to exactly one of them,
so each order is cooked once and the work is shared. `prefetch: 1` in kitchen-service's
`application.yml` means an instance takes a new ticket only when it has finished the last one, so the
work spreads fairly. Compare with lesson 1: different services get a copy each (their own queues),
instances of one service share (one queue).

### 5. Idempotent consumer

RabbitMQ delivers messages **at least once**. After a crash or a lost acknowledgement, the same message
can arrive again. The demo publishes the same OrderPlaced (same `eventId`) twice through the management
API:

```bash
curl -u guest:guest -H 'Content-Type: application/json' \
  -X POST http://localhost:15672/api/exchanges/%2F/canteen.events/publish \
  -d '{"routing_key":"order.placed","properties":{"content_type":"application/json"},"payload_encoding":"string",
       "payload":"{\"eventId\":\"e-42\",\"eventType\":\"OrderPlaced\",\"orderId\":\"o-42\",\"total\":4.00}"}'
# run it twice, then:
docker compose logs payment-service | grep e-42
```

payment-service logs one `Payment APPROVED` and one `Duplicate OrderPlaced ... ignored`. It remembers
the `eventId`s it has processed (`PaymentService.handle`).

order-service is idempotent in a different way: an order only moves forward
(`PENDING -> PAID -> READY`), so a repeated or late event is simply ignored (`Order.canMoveTo`).

### 6. Poison messages and the dead-letter queue

The demo publishes an OrderPlaced without `orderId`, and a message that is not JSON at all. Neither can
ever be processed. Without a plan, a consumer would fail, the message would go back to the queue, and
it would fail again, forever.

Here, each listener validates the event and throws `AmqpRejectAndDontRequeueException`. A body that is
not JSON throws `MessageConversionException`. Both skip the retries and are rejected, so RabbitMQ moves
the message to `payment-service.order-placed.dlq`. Other failures (say, a bug or a database that is
briefly down) are retried 3 times, 1 s then 2 s apart, before they go to the DLQ. Watch it in the UI.

## Project layout

```
.
├── pom.xml                  parent POM: Spring Boot 4.2, the four modules
├── mvnw, mvnw.cmd, .mvn/    Maven Wrapper
├── docker-compose.yml       RabbitMQ + the four services
├── scripts/demo.sh          the six lessons, with checks
├── requests.http            HTTP requests to try by hand
├── docs/LAB.md              hands-on lab for class, with exercises
├── order-service/           HTTP API, starts the saga, tracks order status
├── payment-service/         card limit rule, idempotent consumer
├── kitchen-service/         competing consumers, prefetch 1
└── notification-service/    subscribes to everything, HTTP feed
```

Every service looks the same inside (`src/main/java/com/example/canteen/<service>/`):

| File | What it does |
|---|---|
| `MessagingConfig.java` | exchange and queue names, queue + DLQ declarations, JSON converter, retry rule |
| `events/*.java` | the event records this service publishes or reads (its own copies) |
| `*Listener.java` / `Kitchen.java` | the `@RabbitListener` methods |
| `*Service.java` | the business logic, plain Java plus `AmqpTemplate` |
| `src/main/resources/application.yml` | port, RabbitMQ connection, listener retry and prefetch |

The services share **no code**. Each has its own copy of `MessagingConfig` and its own event records.
That is deliberate: a service can change and deploy on its own.

## Messaging design, in short

- **One topic exchange.** `canteen.events`, durable. Routing keys say who and what:
  `order.placed`, `payment.approved`, `payment.declined`, `kitchen.order-ready`.
- **The consumer owns its queue.** Each service declares its queues and bindings at startup
  (Spring AMQP `Declarables`), named `<service>.<event>`. The publisher knows only the exchange and the
  routing key, so you can add a consumer without touching the publisher. Every service also declares
  the exchange; declaring something that already exists is harmless.
  One catch: a message sent before any queue is bound is dropped. Start consumers first on a fresh
  broker (`--wait` takes care of that here).
- **JSON with an envelope.** Every event starts with `eventId`, `eventType`, `occurredAt`, `orderId`,
  then its own fields. Each service has its own small records and declares only the fields it reads
  (a "tolerant reader"). Spring's `__TypeId__` header, which would carry a Java class name, is switched
  off; the listener's parameter type decides how the JSON is read. The contract is the routing key plus
  the JSON, not a shared Java class.
- **Durable and persistent.** Queues are durable and messages are persistent (the default), so they
  survive a broker restart. The broker keeps its data in a Docker volume.
- **Retries, then the DLQ.** Listener retry: 3 attempts, 1 s then 2 s. Then the message is rejected
  without requeue and RabbitMQ dead-letters it through `canteen.dlx` to `<queue>.dlq`. Malformed
  messages skip the retries. Note: Spring logs "Retries exhausted" for those too.
- **Reliable publishing is the next step.** `order-service` saves the order and then publishes
  OrderPlaced. These are two separate writes. If the broker is down between them, the order exists
  but nobody ever hears about it. This is the *dual-write problem*. Publisher confirms (a broker ack
  per message) tell you the broker got the message, but they don't make "save + publish" atomic. The
  real fix is the **Transactional Outbox**: write the event into an `outbox` table in the same database
  transaction as the order, and let a separate relay publish it. It is an exercise in
  [docs/LAB.md](docs/LAB.md).
- **Classic queues.** Fine for one broker in Docker. In production you would use replicated *quorum
  queues*: `QueueBuilder.durable(name).quorum()`.

## Concepts and where to find them

| Concept (*Microservices Patterns*) | In this project | Where in the code |
|---|---|---|
| Messaging / asynchronous messaging (ch. 3) | services talk only through RabbitMQ; HTTP only at the edge | `*/MessagingConfig.java`, `docker-compose.yml` |
| Domain events (ch. 5) | OrderPlaced, PaymentApproved, PaymentDeclined, OrderReady | `order-service/.../events/OrderPlaced.java` and friends |
| Publish-subscribe channel (ch. 3) | a topic exchange; every interested service has its own queue | `MessagingConfig.topology()`; notification-service binds `#` |
| Point-to-point channel, competing consumers (ch. 3) | one queue, many kitchen instances | `kitchen-service/.../Kitchen.java`, `prefetch: 1` |
| Choreography-based saga (ch. 4) | no orchestrator; each service reacts and publishes the next event | `OrderService.place`, `PaymentService.handle`, `Kitchen.onPaymentApproved`, `OrderEventListener` |
| Idempotent consumer (ch. 3, "handling duplicate messages") | processed event ids; forward-only state machine | `PaymentService.handle`, `Order.canMoveTo` |
| Dead letter channel (from *Enterprise Integration Patterns*) | `canteen.dlx` + `<queue>.dlq`, retries first | `MessagingConfig.queueWithDeadLetterQueue`, `application.yml` |
| Transactional outbox (ch. 3), the next step | not implemented; the dual write is marked | comment in `OrderService.place`, exercise in `docs/LAB.md` |
| Eventual consistency | `202 Accepted` + polling `GET /orders/{id}` | `OrderController.place` |

## Why RabbitMQ and not Kafka

Both are fine message brokers. They have different mental models.

**RabbitMQ** is a broker with **queues**. A publisher sends to an exchange, the exchange routes copies
into queues, a consumer takes a message and acknowledges it, and then it is gone. You get flexible
routing (topic, direct, fanout), per-message acknowledgements, requeue and dead-lettering built in.
It runs as one small container with a web UI. For learning messaging, "a queue is a mailbox" is the
easiest model to start from.

**Kafka** is a distributed, append-only **log**, split into partitions. Consumers do not remove messages;
they remember an *offset* (how far they have read). Messages stay for a configured time, so you can
replay history. Consumers in a *consumer group* split the partitions between them. Kafka shines for
high-throughput event streams, stream processing, and event sourcing, where keeping and replaying the
history matters. It is more to run and to understand at first.

How the lessons would look with Kafka:

| Lesson | RabbitMQ (here) | Kafka |
|---|---|---|
| Publish-subscribe | one queue per service, bound to the exchange | one consumer group per service on the same topic |
| Competing consumers | several consumers on one queue | several consumers in one group; at most one per partition, so partitions limit scaling |
| Temporal decoupling | messages wait in a durable queue | messages stay in the log; the consumer resumes from its committed offset (and could even replay from the start) |
| Idempotent consumer | needed: at-least-once delivery | still needed: after a crash a consumer re-reads from its last committed offset |
| Dead-letter queue | built in: `x-dead-letter-exchange` | not built in; the client library publishes to a separate "DLT" topic (Spring Kafka: `DeadLetterPublishingRecoverer`). A poison record otherwise blocks its partition |
| Ordering | per queue, with one consumer | per partition (by key, e.g. `orderId`) |

## Running a service from your IDE

The services connect to `localhost:5672` by default. Start only RabbitMQ in Docker, then run a service
from the IDE or with Maven:

```bash
docker compose up -d --wait rabbitmq
./mvnw -pl order-service spring-boot:run
```

If the same service is also running in Docker, stop it first (`docker compose stop order-service`),
or the port is taken.

## Troubleshooting

- **`PRECONDITION_FAILED - inequivalent arg ...` at startup.** You changed a queue's arguments
  (for example the dead-letter settings), but RabbitMQ still has the old queue. Delete the queue in the
  UI, or start fresh with `docker compose down -v`.
- **Port already in use.** Something else uses 9001, 9004, 5672 or 15672. Stop it, or change the left
  side of the port mapping in `docker-compose.yml`.
- **A service is `unhealthy`.** `docker compose logs <service>`. `/actuator/health` also reports
  whether RabbitMQ is reachable.

## Notes for Spring Boot 3 users

This project uses Spring Boot 4.2 (Spring Framework 7, Spring AMQP 4, Jackson 3). Things that moved:

- The RabbitMQ starter is `spring-boot-starter-rabbitmq`. In Boot 4.2, `spring-boot-starter-amqp`
  is a different thing: a generic AMQP 1.0 client.
- Jackson 3 lives in `tools.jackson.*`. The JSON converter is `JacksonJsonMessageConverter`
  (the old `Jackson2JsonMessageConverter` is for Jackson 2).
- Retry uses Spring Framework's own retry support instead of Spring Retry. The property is
  `spring.rabbitmq.listener.simple.retry.max-retries` (retries after the first attempt).
- Test support is split per technology: `@WebMvcTest` needs `spring-boot-starter-webmvc-test` and lives
  in `org.springframework.boot.webmvc.test.autoconfigure`. Use `@MockitoBean` instead of `@MockBean`.
- Testcontainers 2: artifacts are `testcontainers-rabbitmq` and `testcontainers-junit-jupiter`; the class
  is `org.testcontainers.rabbitmq.RabbitMQContainer`.

## Versions

Java 21, Spring Boot 4.2.0 (Spring AMQP 4.2.0, Spring Framework 7.1.0, Jackson 3.1), Maven 3.9.11 via
the wrapper, RabbitMQ 4 (`rabbitmq:4-management-alpine`), `eclipse-temurin:21-jre-alpine`,
Testcontainers 2.0.
