# Canteen EDA: event-driven microservices with RabbitMQ

A small, working example of an **event-driven architecture** (EDA) in Java. Spring Boot services run a
campus canteen. They never call each other. They only send and receive **events** through
**RabbitMQ**. The same order flow runs in **two topologies**: the *broker topology* (no coordinator,
the default) and the *mediator topology* (one central event mediator, `?topology=mediator`).

It is a teaching boilerplate for a software architecture course. The course's EDA lecture is the
primary source. The README follows its outline: 1 Introduction, 2 Event modeling, 3 Event handling
(3.1 mediator topology, 3.2 broker topology), then the lessons and a summary. It uses the lecture's
words: event, event processor, event channel, event queue, event mediator, event broker. Where a book
names something differently, the lecture's word wins. The lecture's own reference is Mark Richards,
*Software Architecture Patterns* (O'Reilly). Where it helps, we cross-reference Chris Richardson,
*Microservices Patterns* (Manning, 2018): asynchronous messaging (ch. 3), sagas (ch. 4) and domain
events (ch. 5). [docs/SLIDES.md](docs/SLIDES.md) walks through the lecture slide by slide and says what
to show here.

A companion project, [microservices-demo](https://github.com/pradyunuydarp/microservices-demo), builds
the same canteen with synchronous REST calls, so you can compare the two styles.

What you can see and try here:

- publish an event, consume it, and fan it out to many consumers (topic model)
- point-to-point channels and an event mediator that runs the flow (queue model, mediator topology)
- competing consumers: several instances share one queue
- durable queues that keep messages while a consumer is down
- retries with backoff, and a dead-letter queue for messages that cannot be processed
- an idempotent consumer that ignores duplicates
- eventual consistency: the API answers `202 Accepted` and the client polls

## Quick start

You need JDK 21 (any distribution), Docker with Compose v2, and `curl` + `bash` for the demo script
(on Windows use Git Bash or WSL). You do not need Maven: use the wrapper `./mvnw` (`mvnw.cmd` on Windows).

```bash
./mvnw -q package -DskipTests          # build the five jars
docker compose up -d --build --wait    # start RabbitMQ and the services, wait until healthy
scripts/demo.sh                        # walk through the seven lessons; ends with PASS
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
curl -i -X POST 'localhost:9001/orders?topology=mediator' -H 'Content-Type: application/json' \
  -d '{"customerName":"Farah","items":[{"name":"Pongal","quantity":2,"price":3.50}]}'
curl localhost:9001/orders/<id from the Location header>
curl localhost:9004/notifications
docker compose logs order-mediator     # the mediator's step log, one line per step
```

### The RabbitMQ management UI

Open <http://localhost:15672> and log in with **guest / guest**. This is RabbitMQ's default for local
development only; never use it on a real server.

What to look at:

- **Exchanges -> canteen.events -> Bindings.** Six bindings, one per queue. This is the broker
  topology's whole routing table. The type is `topic`.
- **Exchanges -> canteen.mediator -> Bindings.** Six more bindings, each with the queue's own name as
  the routing key. This is the mediator topology's routing table. The type is `direct`.
- **Queues.** Twelve queues and twelve `.dlq` queues: six for each topology. Watch *Ready* (waiting),
  *Unacked* (being processed) and the message rates while the demo runs.
- **Queues -> kitchen-service.payment-approved -> Consumers.** One consumer per kitchen instance.
  Scale the kitchen and watch the number change.
- **Queues -> payment-service.order-placed.dlq -> Get messages.** The dead letters. The `x-death`
  header says which queue rejected the message and why.
- **Connections / Channels.** One connection per running service instance, named after the service
  (see `connectionName()` in `MessagingConfig`). Three kitchen instances: three connections.
- **Exchanges -> canteen.events -> Publish message.** Publish an event by hand
  (set the property `content_type` = `application/json`).

The UI refreshes its numbers every 5 seconds, so give it a moment.

## 1. Introduction

In an event-driven architecture, **events** play the central role. We describe what the system must do
as **states and state changes**: an order is `PENDING`, then `PAID`, then `READY` (or `DECLINED`). An
event such as OrderPlaced or PaymentApproved says that something happened. The event triggers a
**handler**, and the handler changes the state. Here a handler is a `@RabbitListener` method.

### Key characteristics, in this repo

| Characteristic (EDA lecture) | What it looks like here | See it |
|---|---|---|
| The requester **fires and forgets**: it does not wait | `POST /orders` answers `202 Accepted` at once. `convertAndSend` hands the event to RabbitMQ and returns; it does not wait for any consumer | lesson 1, `OrderController.place` |
| The provider **receives and processes anytime** | durable queues keep events while a service is down; it catches up later | lesson 3 |
| ... **anywhere** | any instance of a service may take the next message; three kitchens share one queue | lesson 4 |
| Requester and provider are **decoupled** | a publisher knows an exchange and a routing key, never another service | every `MessagingConfig` |
| **Different servers** | each service runs in its own container (it could be its own machine); they share only RabbitMQ's address | `docker-compose.yml` |
| **Different languages** | `demo.sh` publishes events with `curl` through RabbitMQ's HTTP API, and the Java services process them. Any language with an AMQP client can join | lessons 5 and 6 |

The lecture's Internet-banking example (a request for an annual statement goes into one queue, and one
handler does the slow work later) is the warm-up of the lab: [docs/LAB.md](docs/LAB.md), step W.

### The system

| Service | Port | Role | Consumes | Sends |
|---|---|---|---|---|
| `order-service` | 9001 (HTTP) | starts the flow, tracks order status | PaymentApproved, PaymentDeclined, OrderReady; OrderStatusChanged (mediator) | OrderPlaced |
| `payment-service` | none | event processor: card limit, idempotent | OrderPlaced; ChargePayment (mediator) | PaymentApproved or PaymentDeclined; PaymentResult (mediator) |
| `kitchen-service` | none, scalable | event processor: cooks, competing consumers | PaymentApproved; PrepareOrder (mediator) | OrderReady; OrderPrepared (mediator) |
| `notification-service` | 9004 (HTTP) | subscribes to every event (`#`) | every event on `canteen.events` | nothing |
| `order-mediator` | none, one instance | event mediator of the mediator topology | OrderPlaced, PaymentResult, OrderPrepared | ChargePayment, PrepareOrder, OrderStatusChanged |

The rules of the canteen:

- An order is paid by campus card. A total up to and including **100.00** is approved. Above that it is
  declined ("over the campus card limit").
- The kitchen cooks paid orders only. Each ticket takes 2 to 3 seconds.
- The notification service tells the customer what happened, and keeps the last 100 messages.

## 2. Event modeling

The lecture models a system with four ideas: an **object** goes through **states**; **actions** change
the state; **events** say that something happened and trigger actions. Together, State, Event and Action
form the **SEA model**. For the canteen:

| SEA idea | In this repo |
|---|---|
| Object | an `Order` (`order-service/.../Order.java`) |
| State | `Order.status`: `PENDING`, `PAID`, `DECLINED`, `READY` (`OrderStatus.java`) |
| Action | a method that handles an event or a user request: `OrderService.place` (user action), every `@RabbitListener` method (system actions) |
| Event | a record in a service's `events/` folder, sent through RabbitMQ: OrderPlaced, PaymentApproved, ... |

### The order's states

```mermaid
stateDiagram-v2
    [*] --> PENDING: OrderService.place() fires ORDER_PLACED
    PENDING --> PAID: PAYMENT_APPROVED
    PENDING --> DECLINED: PAYMENT_DECLINED
    PAID --> READY: ORDER_READY
    DECLINED --> [*]
    READY --> [*]
```

In the mediator topology the same three moves arrive as ORDER_STATUS_CHANGED (`PAID`, `DECLINED`,
`READY`), decided by the mediator. One extra arrow is in the code but not in the picture: `PENDING ->
READY` is allowed too, because OrderReady can overtake PaymentApproved (two queues, two consumers);
see `Order.canMoveTo`. A mediated order also has a *composite* state: order-service says `PAID` while the
mediator's workflow says `WAITING_FOR_KITCHEN`.

### Event names, two ways

The lecture writes events as `ORDER_PLACED`. The code uses a record name (also the `eventType` field)
and a routing key. They are the same event:

| Lecture style | Record / `eventType` | Routing key or channel | Exchange | Topology |
|---|---|---|---|---|
| `ORDER_PLACED` | `OrderPlaced` | `order.placed` | `canteen.events` | broker |
| `ORDER_PLACED` | `OrderPlaced` | `order-mediator.order-placed` (the mediator's event queue) | `canteen.mediator` | mediator |
| `PAYMENT_APPROVED` | `PaymentApproved` | `payment.approved` | `canteen.events` | broker |
| `PAYMENT_DECLINED` | `PaymentDeclined` | `payment.declined` | `canteen.events` | broker |
| `ORDER_READY` | `OrderReady` | `kitchen.order-ready` | `canteen.events` | broker |
| `CHARGE_PAYMENT` | `ChargePayment` | `payment-service.charge-payment` | `canteen.mediator` | mediator |
| `PAYMENT_RESULT` | `PaymentResult` | `order-mediator.payment-result` | `canteen.mediator` | mediator |
| `PREPARE_ORDER` | `PrepareOrder` | `kitchen-service.prepare-order` | `canteen.mediator` | mediator |
| `ORDER_PREPARED` | `OrderPrepared` | `order-mediator.order-prepared` | `canteen.mediator` | mediator |
| `ORDER_STATUS_CHANGED` | `OrderStatusChanged` | `order-service.order-status` | `canteen.mediator` | mediator |

### The SEA table: broker topology

Read a row like this: the **trigger** action fires the **event**; the event means the order is now in
that **state** (order-service records it with `OrderService.apply`); the event invokes the **reactions**.

| TRIGGER (ACTIONS) | OBJECT STATE | EVENT | REACTION (ACTIONS) |
|---|---|---|---|
| `OrderController.place()` -> `OrderService.place()` (user action) | `PENDING` | `ORDER_PLACED` | `OrderPlacedListener.onOrderPlaced()`, `NotificationListener.onEvent()` |
| `OrderPlacedListener.onOrderPlaced()` -> `PaymentService.handle()`, total <= 100.00 | `PAID` | `PAYMENT_APPROVED` | `OrderEventListener.onPaymentApproved()`, `Kitchen.onPaymentApproved()`, `NotificationListener.onEvent()` |
| `OrderPlacedListener.onOrderPlaced()` -> `PaymentService.handle()`, total > 100.00 | `DECLINED` | `PAYMENT_DECLINED` | `OrderEventListener.onPaymentDeclined()`, `NotificationListener.onEvent()` |
| `Kitchen.onPaymentApproved()` | `READY` | `ORDER_READY` | `OrderEventListener.onOrderReady()`, `NotificationListener.onEvent()` |

### The SEA table: mediator topology

Here the state column has two parts: the order's status in order-service, and the mediator's workflow
state (`OrderWorkflows.State`).

| TRIGGER (ACTIONS) | OBJECT STATE (order / workflow) | EVENT | REACTION (ACTIONS) |
|---|---|---|---|
| `OrderController.place()` -> `OrderService.place()`, `?topology=mediator` | `PENDING` / none yet | `ORDER_PLACED` | `OrderMediator.onOrderPlaced()` |
| `OrderMediator.onOrderPlaced()` | `PENDING` / `WAITING_FOR_PAYMENT` | `CHARGE_PAYMENT` | `ChargePaymentListener.onChargePayment()` |
| `ChargePaymentListener.onChargePayment()` -> `PaymentService.charge()` | unchanged until the mediator decides | `PAYMENT_RESULT` | `OrderMediator.onPaymentResult()` |
| `OrderMediator.onPaymentResult()`, approved | `PAID` / `WAITING_FOR_KITCHEN` | `ORDER_STATUS_CHANGED` (PAID) and `PREPARE_ORDER` | `OrderEventListener.onOrderStatusChanged()`, `Kitchen.onPrepareOrder()` |
| `OrderMediator.onPaymentResult()`, declined | `DECLINED` / `DECLINED` | `ORDER_STATUS_CHANGED` (DECLINED) | `OrderEventListener.onOrderStatusChanged()` |
| `Kitchen.onPrepareOrder()` | `PAID` / `WAITING_FOR_KITCHEN` | `ORDER_PREPARED` | `OrderMediator.onOrderPrepared()` |
| `OrderMediator.onOrderPrepared()` | `READY` / `COMPLETED` | `ORDER_STATUS_CHANGED` (READY) | `OrderEventListener.onOrderStatusChanged()` |

### The key principles, in the code

The lecture gives four rules. This is where the code follows them.

- **Actions never invoke other actions.** No service calls another service. There is no HTTP client in
  any service (`grep -rE "RestClient|RestTemplate|WebClient" */src/main` finds nothing), and no listener
  method is called by code: only RabbitMQ (through Spring's listener container) calls it. Even the
  mediator does not call payment-service; it sends a message to payment-service's channel.
  One clarification: `OrderPlacedListener.onOrderPlaced()` calls `PaymentService.handle()` in the same
  service. That is one action split in two (a message adapter and its business logic), not one action
  calling another.
- **Actions handle events (business logic).** The card limit (`PaymentService.approves`), the cooking
  (`Kitchen.cook`), the forward-only order (`Order.canMoveTo`), the workflow (`OrderWorkflows`).
- **Actions fire events.** A listener's only way out is `amqp.convertAndSend(...)`. Look at the end of
  `PaymentService.handle`, `Kitchen.onPaymentApproved` and `OrderMediator.carryOut`.
- **Events invoke actions.** The routing table (bindings) decides which action an event reaches.
  Nobody calls `Kitchen.onPaymentApproved()`; a PaymentApproved in its queue does.

Every `@RabbitListener` method has a short comment with its SEA role: which event invokes it, which
event it fires, and that it never calls another action.

## 3. Event handling

There are two ways to handle the events of a flow. Both run here, on the same services, for the same
canteen order. You pick one per order.

| | 3.1 Mediator topology | 3.2 Broker topology |
|---|---|---|
| Start it with | `POST /orders?topology=mediator` | `POST /orders` (the default) |
| Who knows the flow? | one place: `order-mediator` (centralised orchestration) | nobody; it emerges from who listens to what (distributed) |
| Exchange | `canteen.mediator`, direct: point-to-point channels | `canteen.events`, topic: publish-subscribe |
| What travels | requests to one processor (ChargePayment, PrepareOrder) and replies | events about what happened (PaymentApproved, ...) |
| Processors know | their one job and the reply address in the message | their one job and which events they care about |
| Add a new step | change the mediator | add a subscriber; change nobody |
| "Where is order X stuck?" | ask the mediator (its log, its workflow state) | follow the events through several services |
| Richardson, ch. 4 | orchestration-based saga | choreography-based saga |
| Lessons | 7 | 1 to 6 |

### 3.1 Mediator topology

A central **event mediator** receives the initial event and orchestrates the steps: it sends one
message per step to a dedicated **event channel**, and the **event processor** behind that channel does
the work and reports back. Here:

| Lecture concept | In this repo |
|---|---|
| Event queue | `order-mediator.order-placed`: order-service sends the initial OrderPlaced here |
| Event mediator | `order-mediator`: `OrderMediator` (listeners and sending) and `OrderWorkflows` (rules and state) |
| Event channels | `payment-service.charge-payment`, `kitchen-service.prepare-order`, `order-service.order-status`, all on the direct exchange `canteen.mediator` |
| Event processors | payment-service (`ChargePaymentListener`), kitchen-service (`Kitchen.onPrepareOrder`), and order-service, which records the status |

```mermaid
flowchart LR
    client([client]) -- "POST /orders?topology=mediator" --> order[order-service]
    order -- OrderPlaced --> eq[["order-mediator.order-placed<br/>(event queue)"]]
    eq --> mediator["order-mediator<br/>(event mediator)"]
    mediator -- ChargePayment --> c1[["payment-service.charge-payment"]] --> payment[payment-service]
    mediator -- PrepareOrder --> c2[["kitchen-service.prepare-order"]] --> kitchen["kitchen-service<br/>(1..N instances)"]
    mediator -- OrderStatusChanged --> c3[["order-service.order-status"]] --> order
    payment -- PaymentResult --> r1[["order-mediator.payment-result"]] --> mediator
    kitchen -- OrderPrepared --> r2[["order-mediator.order-prepared"]] --> mediator
```

Every arrow goes through the direct exchange `canteen.mediator` (left out to keep the picture readable).
Every queue has a dead-letter queue, as in the broker topology.

```mermaid
sequenceDiagram
    actor C as Client
    participant O as order-service
    participant M as order-mediator
    participant P as payment-service
    participant K as kitchen-service

    C->>O: POST /orders?topology=mediator
    O->>O: save order as PENDING
    O-)M: OrderPlaced (event queue)
    O-->>C: 202 Accepted, Location: /orders/{id}
    M->>M: workflow WAITING_FOR_PAYMENT
    M-)P: ChargePayment (reply_to: payment-result)
    P-)M: PaymentResult
    alt approved (total <= 100.00)
        M->>M: WAITING_FOR_KITCHEN
        M-)O: OrderStatusChanged PAID
        M-)K: PrepareOrder with the items (reply_to: order-prepared)
        K->>K: cook for 2-3 s
        K-)M: OrderPrepared
        M->>M: COMPLETED
        M-)O: OrderStatusChanged READY
    else declined (total > 100.00)
        M->>M: DECLINED
        M-)O: OrderStatusChanged DECLINED
    end
    C->>O: GET /orders/{id} (poll until READY or DECLINED)
```

How it is built:

- **A direct exchange for point-to-point channels.** `canteen.mediator` delivers a message to the queue
  bound with exactly its routing key, and each queue is bound with its own name. So a routing key reaches
  exactly one queue. We could have used RabbitMQ's default exchange, which also routes by queue name, but
  its bindings are invisible; a named exchange shows the routing table in the UI, and the demo checks it.
- **The consumer still owns its queue.** payment-service declares `payment-service.charge-payment`,
  kitchen-service `kitchen-service.prepare-order`, order-service `order-service.order-status`, and the
  mediator its event queue and its two reply queues.
- **A return address.** The mediator puts `reply_to = canteen.mediator/order-mediator.payment-result`
  on a ChargePayment. payment-service replies to whatever address it finds there (`PaymentService.charge`).
  So a processor does not know who asked, or what comes next. Look at a message in the UI
  (docs/LAB.md, step 5) and you will see the property.
- **The processors do not publish business events.** In this topology payment-service and the kitchen
  reply only to the mediator. Nothing reaches `canteen.events`, so notification-service (bound to `#`)
  sees nothing of a mediated order. Lesson 7 checks that.
- **Same business logic.** `ChargePaymentListener` uses the same card limit and the same processed-id
  check as the broker topology; `Kitchen.onPrepareOrder` the same cooking.
- **Idempotent and safe to retry.** Retries and DLQs apply to all six new queues. The mediator's workflow
  only moves forward, so duplicate or late replies are ignored (`OrderWorkflows`). Its requests have ids
  made from the order id (`<orderId>:ChargePayment`), so if the mediator ever sends one twice,
  payment-service still charges once. If sending fails, the mediator undoes the step
  (`OrderWorkflows.rollBack`) so that Spring's retry can do it again.

#### The missing piece: where does the state live?

The lecture asks how processors learn the state, change it, and tell each other. Its answer is a
**shared database**: messages carry only ids ("no data object passing"), and every processor reads and
writes the same tables. The mediator checks the database to see whether a step is done.

This repo answers differently, because each service owns its data (*database per service*):

- The **mediator holds the workflow state**: which step each order is at, plus the data later steps
  need (`OrderWorkflows.Workflow`: the total and the items).
- **Messages carry the data they need** (*event-carried state*): ChargePayment carries the amount,
  PrepareOrder the items, OrderStatusChanged the new status. No processor looks anything up.
- **Each service keeps its own data**: order-service its orders, payment-service its processed payments.

What each choice gives and costs:

| | Event-carried state (here) | Shared database (the lecture's approach) |
|---|---|---|
| Coupling | services share only message formats; each can change its tables, deploy and scale alone | every service depends on the same schema; one table change touches many services |
| Messages | bigger: they carry data, and their format is a contract to evolve with care | tiny: just ids |
| Freshness | a message is a copy; it can be out of date by the time it is read (the kitchen sees the items as ordered) | everyone reads the latest data |
| Failure | no shared database to go down or to become the bottleneck | the database is a single point of failure and a shared bottleneck |
| "Show me order X" | ask several services, or build a read model from the events | one query |
| Transactions | no transaction across services; that is why we need sagas, idempotency and retries | one local transaction can cover several steps |
| Where the flow's state is kept | in the mediator; here only in memory, so a restart forgets running workflows | in the database, durable by default |

Richardson's version of this topology is the **orchestration-based saga** (ch. 4): the mediator is the
*saga orchestrator*, ChargePayment and PrepareOrder are *command messages*, PaymentResult and
OrderPrepared are *reply messages*, and the orchestrator stores its saga state in its own database.

Limits of this teaching version: run one mediator instance (its state is in memory); there are no
timeouts (if the kitchen never answers, the workflow waits forever); and a mediator restart loses
running workflows. docs/LAB.md, step 5, lets you see each of these.

### 3.2 Broker topology

There is **no central mediator**. Each event processor is an autonomous agent: it reacts to an event and
may raise a new one. The flow comes from **event chaining**: OrderPlaced -> PaymentApproved ->
OrderReady. The **event broker** (RabbitMQ) is "dumb": it matches routing keys against bindings and
knows nothing about the order of the steps.

| Lecture concept | In this repo |
|---|---|
| Event broker | RabbitMQ, with the topic exchange `canteen.events` |
| Event channels | routing keys (topics) `order.placed`, `payment.approved`, ..., and each subscriber's own queue |
| Event processors | payment-service, kitchen-service, order-service, notification-service |
| A processor raises new events | `PaymentService.handle` publishes PaymentApproved; `Kitchen.onPaymentApproved` publishes OrderReady |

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

Placing an order starts a **choreography-based saga** (Richardson, ch. 4): there is no central
coordinator. Each service reacts to an event and publishes the next one.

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

### 3.3 Queue model and topic model

The lecture names two ways to implement either topology.

- **Queue model (point-to-point).** A message goes into one queue; a queue manager takes it out and
  hands it to the queue's processor. It is processed once. Here: every channel on `canteen.mediator`,
  and the annual-statement queue of the lab's warm-up.
- **Topic model (publish-subscribe).** A publisher writes to a topic; a topic manager copies the message
  to every subscriber of that topic. Here: `canteen.events`. One OrderPlaced reaches payment-service
  *and* notification-service.

RabbitMQ builds both from the same two parts: **exchanges route, queues hold**. A direct exchange with
one queue per routing key gives the queue model. A topic exchange with many bindings gives the topic
model. Note that even in the topic model each subscriber reads from its own queue, and several instances
of one subscriber compete for that queue's messages (lesson 4): the queue model lives inside the topic
model.

| | Queue model | Topic model |
|---|---|---|
| A message reaches | one queue, one consumer | every queue whose binding matches |
| RabbitMQ | direct exchange, routing key = queue name (or the default exchange) | topic exchange, routing key = topic, binding patterns `*` and `#` |
| Here | `canteen.mediator` | `canteen.events` |
| Typical message | "do this" (a request to one processor) | "this happened" (an event for whoever cares) |

### 3.4 From the lecture's words to RabbitMQ and Spring

| EDA lecture | RabbitMQ / Spring AMQP | In this repo |
|---|---|---|
| event | a message: a JSON body plus properties (`content_type`, `reply_to`, ...) | the records in each service's `events/` folder |
| event broker | the RabbitMQ server | the `rabbitmq` container |
| event channel (broker topology) | a topic exchange plus a routing key; each subscriber reads its own bound queue | `canteen.events` + `order.placed`, `payment.approved`, ... |
| event channel (mediator topology) | a queue read by one processor, reached through a direct exchange | `payment-service.charge-payment`, `kitchen-service.prepare-order`, `order-service.order-status` |
| event queue | a queue that holds the initial events | `order-mediator.order-placed`. In the broker topology the initial event goes straight to the topic exchange, and each subscriber's queue holds its copy |
| event mediator | a service that reads the event queue and sends to the channels | `order-mediator` (`OrderMediator`, `OrderWorkflows`) |
| event processor | a service with `@RabbitListener` classes | payment-service, kitchen-service, order-service, notification-service |
| queue | a durable RabbitMQ queue | `QueueBuilder.durable(...)` in each `MessagingConfig` |
| queueProcessor | a `@RabbitListener` method: the business logic for one queue | `Kitchen.onPaymentApproved`, `ChargePaymentListener.onChargePayment`, ... |
| queueManager | Spring's listener container, `SimpleMessageListenerContainer`: it consumes from the queue, converts the JSON, calls the method, acknowledges, retries | configured under `spring.rabbitmq.listener.simple` in each `application.yml` (`prefetch`, `retry`) |
| topic | a routing key on a topic exchange, and the pattern a subscriber binds with | `order.placed`, `payment.approved`, `#` |
| topic manager | the topic exchange: it copies each message into every queue whose binding matches | `canteen.events` |
| publisher | `AmqpTemplate.convertAndSend(exchange, routingKey, event)` | `OrderService.place`, `PaymentService.handle`, `Kitchen.onPaymentApproved` |
| subscriber | a queue bound to the topic exchange, plus its listener | `notification-service.all-events` bound with `#` |
| fire and forget | `convertAndSend` returns without waiting for a consumer; the HTTP API answers `202 Accepted` | `OrderController.place` |
| receive and process anytime, anywhere | durable queues; any instance may consume | lessons 3 and 4 |
| event chaining | a processor's event triggers the next processor | OrderPlaced -> PaymentApproved -> OrderReady |
| heterogeneous environments | AMQP is a wire protocol with clients in many languages; RabbitMQ also has an HTTP API | `demo.sh` publishes with `curl` (lessons 5 and 6) |

## 4. The seven lessons

`scripts/demo.sh` runs all of them and checks the result. Lessons 1 to 6 use the broker topology,
lesson 7 the mediator topology. Here is what each one shows.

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
the `eventId`s it has processed (`PaymentService.handle`). Note who published: `curl`, not a Java
service. That is the lecture's "heterogeneous environments".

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

### 7. Mediator topology

```bash
curl -i -X POST 'localhost:9001/orders?topology=mediator' -H 'Content-Type: application/json' \
  -d '{"customerName":"Farah","items":[{"name":"Pongal","quantity":2,"price":3.50}]}'
docker compose logs order-mediator | grep <id>
```

The same canteen, run by an event mediator. A cheap order ends `READY`, an expensive one `DECLINED`,
and the kitchen never sees the declined one, because the mediator never sends it a PrepareOrder. The
order's JSON says `"topology":"MEDIATOR"`, and its history shows two OrderStatusChanged entries from the
mediator. The mediator's log tells the whole story of the order in one place:

```
[order 58d3...] got OrderPlaced (total 7.00): START -> WAITING_FOR_PAYMENT
[order 58d3...] sent ChargePayment to payment-service.charge-payment (reply to canteen.mediator/order-mediator.payment-result)
[order 58d3...] got PaymentResult (approved): WAITING_FOR_PAYMENT -> WAITING_FOR_KITCHEN
[order 58d3...] sent OrderStatusChanged(PAID) to order-service.order-status
[order 58d3...] sent PrepareOrder to kitchen-service.prepare-order (reply to canteen.mediator/order-mediator.order-prepared)
[order 58d3...] got OrderPrepared (cooked by 01c0ddadbe45): WAITING_FOR_KITCHEN -> COMPLETED
[order 58d3...] sent OrderStatusChanged(READY) to order-service.order-status
```

Then the demo asks the management API about the two exchanges. `canteen.mediator` is `direct`, and each
of its six routing keys reaches exactly one queue, read by one consumer: point-to-point channels.
`canteen.events` is `topic`, and an event with key `order.placed` is copied to two queues
(`payment-service.order-placed` and `notification-service.all-events` via `#`): fan-out. Finally,
notification-service has nothing about the mediated order: in this topology no event reaches
`canteen.events`.

## 5. Summary

The lecture's summary, and where each part lives here:

| The lecture's summary | In this repo |
|---|---|
| The system is modelled as events | an order changes state only through events (section 2) |
| Events are processed asynchronously | `202 Accepted` and polling; durable queues; nobody waits for anybody |
| Mediator model | `order-mediator`, `?topology=mediator`, lesson 7 (section 3.1) |
| Broker model | the default flow, lessons 1 to 6 (section 3.2) |
| Queue model | the point-to-point channels on `canteen.mediator`; competing consumers on any one queue (section 3.3) |
| Topic model (pub/sub) | `canteen.events`; notification-service bound to `#` (section 3.3) |

The two models and the two implementation approaches combine:

| | Queue model | Topic model |
|---|---|---|
| **Mediator topology** | **here**: every channel is a point-to-point queue (lesson 7). The lecture's exam-evaluation design is in this box too | not built here. A mediator could publish its outcomes on a topic so that anyone may listen: docs/LAB.md, exercise 7 |
| **Broker topology** | inside the topic model: each subscriber's queue, shared by competing consumers (lesson 4) | **here**: `canteen.events` (lessons 1 to 6) |

## Project layout

```
.
├── pom.xml                  parent POM: Spring Boot 4.2, the five modules
├── mvnw, mvnw.cmd, .mvn/    Maven Wrapper
├── docker-compose.yml       RabbitMQ + the five services
├── scripts/demo.sh          the seven lessons, with checks
├── requests.http            HTTP requests to try by hand
├── docs/LAB.md              hands-on lab for class, with exercises
├── docs/SLIDES.md           the EDA lecture, slide by slide, mapped to this repo
├── docs/VIDEO.md            scripts for the two demo videos
├── docs/INSTRUCTOR_NOTES.md answer sketches for the lab's open questions
├── order-service/           HTTP API, starts the flow, tracks order status
├── payment-service/         card limit rule, idempotent consumer
├── kitchen-service/         competing consumers, prefetch 1
├── notification-service/    subscribes to everything, HTTP feed
└── order-mediator/          the event mediator of the mediator topology
```

Every service looks the same inside (`src/main/java/com/example/canteen/<service>/`):

| File | What it does |
|---|---|
| `MessagingConfig.java` | exchange and queue names, queue + DLQ declarations, JSON converter, retry rule |
| `events/*.java` | the event records this service publishes or reads (its own copies) |
| `*Listener.java` / `Kitchen.java` / `OrderMediator.java` | the `@RabbitListener` methods |
| `*Service.java` / `OrderWorkflows.java` | the business logic, plain Java plus `AmqpTemplate` |
| `src/main/resources/application.yml` | port, RabbitMQ connection, listener retry and prefetch |

The services share **no code**. Each has its own copy of `MessagingConfig` and its own event records.
That is deliberate: a service can change and deploy on its own.

## Messaging design, in short

- **Two exchanges, one per topology.** `canteen.events` is a durable **topic** exchange for the broker
  topology. Routing keys say who and what: `order.placed`, `payment.approved`, `payment.declined`,
  `kitchen.order-ready`. `canteen.mediator` is a durable **direct** exchange for the mediator topology;
  its routing key is the name of the one queue it goes to.
- **The consumer owns its queue.** Each service declares its queues and bindings at startup
  (Spring AMQP `Declarables`), named `<service>.<event>`. The publisher knows only the exchange and the
  routing key, so you can add a consumer without touching the publisher. Every service also declares
  the exchanges it uses; declaring something that already exists is harmless.
  One catch: a message sent before any queue is bound is dropped. Start consumers first on a fresh
  broker (`--wait` takes care of that here).
- **JSON with an envelope.** Every event starts with `eventId`, `eventType`, `occurredAt`, `orderId`,
  then its own fields. Each service has its own small records and declares only the fields it reads
  (a "tolerant reader"). Spring's `__TypeId__` header, which would carry a Java class name, is switched
  off; the listener's parameter type decides how the JSON is read. The contract is the routing key plus
  the JSON, not a shared Java class.
- **Requests carry a return address.** In the mediator topology a request (ChargePayment, PrepareOrder)
  has the AMQP property `reply_to` = `canteen.mediator/<reply queue>`. The processor replies there
  (`org.springframework.amqp.core.Address` parses it).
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
| Point-to-point channel, competing consumers (ch. 3) | one queue, many kitchen instances; the mediator's channels | `kitchen-service/.../Kitchen.java`, `prefetch: 1`; `canteen.mediator` |
| Command and reply messages, reply channel (ch. 3) | ChargePayment / PaymentResult, PrepareOrder / OrderPrepared, with `reply_to` | `OrderMediator.carryOut`, `PaymentService.charge`, `Kitchen.onPrepareOrder` |
| Choreography-based saga (ch. 4) | broker topology: no orchestrator; each service reacts and publishes the next event | `OrderService.place`, `PaymentService.handle`, `Kitchen.onPaymentApproved`, `OrderEventListener` |
| Orchestration-based saga (ch. 4) | mediator topology: the mediator tells each participant what to do | `order-mediator/.../OrderMediator.java`, `OrderWorkflows.java` |
| Idempotent consumer (ch. 3, "handling duplicate messages") | processed event ids; forward-only state machines | `PaymentService.handle`/`charge`, `Order.canMoveTo`, `OrderWorkflows` |
| Dead letter channel (from *Enterprise Integration Patterns*) | `canteen.dlx` + `<queue>.dlq`, retries first | `MessagingConfig.queueWithDeadLetterQueue`, `application.yml` |
| Transactional outbox (ch. 3), the next step | not implemented; the dual write is marked | comment in `OrderService.place`, exercise in `docs/LAB.md` |
| Eventual consistency | `202 Accepted` + polling `GET /orders/{id}` | `OrderController.place` |

## Why RabbitMQ and not Kafka

Both are fine message brokers. They have different mental models.

**RabbitMQ** is a broker with **queues**. A publisher sends to an exchange, the exchange routes copies
into queues, a consumer takes a message and acknowledges it, and then it is gone. You get flexible
routing (topic, direct, fanout), per-message acknowledgements, requeue and dead-lettering built in.
It runs as one small container with a web UI. For learning messaging, "a queue is a mailbox" is the
easiest model to start from. It also shows both of the lecture's implementation approaches (queue model
and topic model) with the same parts.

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
| Point-to-point channel (mediator) | a queue with one binding | a topic read by one consumer group; replies need their own topic (no `reply_to` property, a header by convention) |

## Running a service from your IDE

The services connect to `localhost:5672` by default. Start only RabbitMQ in Docker, then run a service
from the IDE or with Maven:

```bash
docker compose up -d --wait rabbitmq
./mvnw -pl order-service spring-boot:run
```

If the same service is also running in Docker, stop it first (`docker compose stop order-service`),
or the port is taken. Ports: order-service 9001, payment-service 9002, kitchen-service 9003,
notification-service 9004, order-mediator 9006.

## Troubleshooting

- **`PRECONDITION_FAILED - inequivalent arg ...` at startup.** You changed a queue's arguments
  (for example the dead-letter settings), but RabbitMQ still has the old queue. Delete the queue in the
  UI, or start fresh with `docker compose down -v`.
- **Port already in use.** Something else uses 9001, 9004, 5672 or 15672. Stop it, or change the left
  side of the port mapping in `docker-compose.yml`.
- **A service is `unhealthy`.** `docker compose logs <service>`. `/actuator/health` also reports
  whether RabbitMQ is reachable.
- **A mediated order stays `PAID` forever.** The kitchen is down (its ticket waits in
  `kitchen-service.prepare-order`), or order-mediator was restarted and forgot the workflow
  (its log says "an order we have no workflow for"). See docs/LAB.md, step 5.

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

## References

- The course's EDA lecture: the primary source. Its outline and its words are used throughout;
  [docs/SLIDES.md](docs/SLIDES.md) maps it slide by slide.
- Mark Richards, *Software Architecture Patterns* (O'Reilly, 2015), chapter 2, "Event-Driven
  Architecture": the lecture's own reference for the mediator and broker topologies.
- Chris Richardson, *Microservices Patterns* (Manning, 2018), a cross-reference: ch. 3 (messaging),
  ch. 4 (sagas), ch. 5 (domain events).
- Gregor Hohpe and Bobby Woolf, *Enterprise Integration Patterns* (Addison-Wesley, 2003): point-to-point
  channel, publish-subscribe channel, return address, dead letter channel.
- RabbitMQ tutorials, <https://www.rabbitmq.com/tutorials>: work queues, publish/subscribe, routing,
  topics, RPC (the `reply_to` property).
- The companion REST version of this canteen:
  [microservices-demo](https://github.com/pradyunuydarp/microservices-demo).
