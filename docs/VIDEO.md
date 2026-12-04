# Recording the two demo videos

Two class videos, about 14 minutes each. They follow the EDA lecture's outline; the lecture is the
source, and its words win (its own reference is Richards, *Software Architecture Patterns*).
Video 1: introduction, event modeling, mediator topology, then broker topology, in the lecture's order.
Video 2: implementation via queues and topics, four cases the lecture does not cover, the summary.

"Lecture" = the EDA lecture's slide numbers ([SLIDES.md](SLIDES.md)). "Demo deck" = the EDA deck made for
these videos. "Beyond the lecture" marks what the slides do not cover; say so on camera.

## Before you record

Build and start (35-45 s), from the repo root:

```bash
./mvnw -q package -DskipTests && docker compose up -d --build --wait
docker compose ps                 # six containers, all (healthy)
```

Reset between takes (about 30 s). It clears every queue and everything the services remember:

```bash
docker compose down -v && docker compose up -d --build --wait
```

Have open:

- the EDA lecture deck in present mode (and the demo deck, if you use it)
- a terminal at about 22 pt, in the repo root, running `bash` (on a Mac, type `bash` first)
- the IDE with the repo, for the files named under **Show**
- the RabbitMQ UI, <http://localhost:15672>, logged in as guest / guest (local only, never on a server)

Paste these helpers once per terminal. They keep the on-camera commands short. The request bodies are
the ones in `demo.sh`; `queue` and `publish` are `demo.sh`'s management-API calls.

```bash
CHEAP='{"customerName":"Asha","items":[{"name":"Masala dosa","quantity":2,"price":3.50}]}'
DEAR='{"customerName":"Big Spender","items":[{"name":"Thali","quantity":20,"price":6.00}]}'

# place_order [cheap|dear] [mediator]: POST /orders, print the status line and Location, keep the id in $ID
place_order() {
  local body=$CHEAP out
  [[ ${1:-cheap} == dear ]] && body=$DEAR
  out=$(curl -si -X POST "localhost:9001/orders${2:+?topology=$2}" \
    -H 'Content-Type: application/json' -d "$body" | tr -d '\r')
  grep -E '^(HTTP|Location)' <<<"$out"
  ID=$(sed -n 's#^Location: .*/orders/##p' <<<"$out")
}

# status [id...]: the status of each order, once (default: $ID)
status() {
  local id
  for id in "${@:-$ID}"; do
    echo "$id $(curl -s "localhost:9001/orders/$id" | grep -o '"status":"[A-Z]*"' | cut -d'"' -f4)"
  done
}

# follow [id]: poll an order until READY or DECLINED, print each new status with the time
follow() {
  local id=${1:-$ID} s last=""
  for _ in $(seq 150); do
    s=$(curl -s "localhost:9001/orders/$id" | grep -o '"status":"[A-Z]*"' | cut -d'"' -f4)
    [[ $s != "$last" ]] && echo "$(date +%T) $s" && last=$s
    [[ $s == READY || $s == DECLINED ]] && return
    sleep 0.2
  done
}

# queue <name>: messages waiting and consumers, from RabbitMQ's management API (as in demo.sh)
queue() { curl -s -u guest:guest "localhost:15672/api/queues/%2F/$1" | grep -oE '"(messages|consumers)":[0-9]+'; }

# publish <routing key> <payload>: put a message on canteen.events through the management API (from demo.sh)
publish() {
  local payload=${2//\"/\\\"}
  curl -s -u guest:guest -H 'Content-Type: application/json' \
    -X POST localhost:15672/api/exchanges/%2F/canteen.events/publish \
    -d "{\"routing_key\":\"$1\",\"payload\":\"$payload\",\"payload_encoding\":\"string\",\"properties\":{\"content_type\":\"application/json\",\"delivery_mode\":2}}"
  echo
}
```

Order ids are UUIDs, so log lines are long. Below, `<id>` is the order id and `<host>` a container id.

---

## Video 1: Thinking in events

Goal: the canteen is modelled as events, and orders run through each topology, mediator first.

| # | Segment | Lecture | Demo deck | Time |
|---|---|---|---|---|
| 1 | Introduction: key characteristics | 3-7 | 2 | 2:00 |
| 2 | Event modeling: the SEA model and the key architecture principles | 8-15 | 3-4 | 3:00 |
| 3 | Mediator topology: event queue, mediator, channels, processors | 16-21 | 6 | 3:00 |
| 4 | The missing piece: where does the state live? | 22-23 | 12 | 2:30 |
| 5 | Broker topology: event chaining, implementation via topics | 31-37 | 5 | 2:30 |
| 6 | Mediator or broker: centralized or distributed orchestration | 17 | 7 | 1:00 |
| | **Total** | | | **14:00** |

### 1. Introduction: key characteristics (lecture 3-7)

**Say**

- Events play the central role. An order's state changes only when an event arrives.
- The requester "fires and forgets": `POST /orders` answers `202 Accepted` at once and does not wait.
- The provider "receives and processes" anytime, anywhere: payment and kitchen work after the answer.
- Requester and provider are decoupled, on different servers (containers). In the REST canteen
  (microservices-demo) the order call waits for menu-service and customer-service.
- Cost: the client gets no result, only an id. It must poll until the state is final.

**Show**

```bash
place_order
follow
```

Slides 6-7 (the banking example): one queue, one handler. LAB step W builds it; just mention it.

**Expect**

- `HTTP/1.1 202` and `Location: http://localhost:9001/orders/<id>`, at once (about 6 ms).
- `follow`: `PENDING` (sometimes skipped, payment takes about 0.2 s), `PAID`, then `READY` 2-3 s later.

### 2. Event modeling: the SEA model and the key architecture principles (lecture 8-15)

**Say**

- The SEA model: State, Event, Action. The object is an `Order`; its states are `PENDING`, `PAID`,
  `DECLINED`, `READY`.
- Actions are methods: `OrderService.place` is a user action; every `@RabbitListener` method is a
  system action.
- The four key principles: actions never invoke other actions; actions handle events; actions fire
  events; events invoke actions.
- Proof of the first one: no service has an HTTP client. Nobody calls a listener; a message does.
- Cost: the flow is spread over many small actions. No single file shows it.

**Show**

```bash
curl -s localhost:9001/orders/$ID | grep -o '"event":"[A-Za-z]*"'
grep -rE "RestClient|RestTemplate|WebClient" */src/main; echo "exit $?"
```

- `order-service/src/main/java/com/example/canteen/order/OrderStatus.java`, lines 3-13: the states.
- README, section 2: the state diagram and "The SEA table: broker topology", next to slides 14-15.
- `kitchen-service/src/main/java/com/example/canteen/kitchen/Kitchen.java`, lines 53-68: the SEA comment
  (invoked by PAYMENT_APPROVED, fires ORDER_READY, never calls another action).

**Expect**

- Three events moved the order: `"event":"OrderPlaced"`, `"event":"PaymentApproved"`, `"event":"OrderReady"`.
- The grep prints nothing, then `exit 1`.

### 3. Mediator topology: event queue, mediator, channels, processors (lecture 16-21)

**Say**

- Two ways to handle events (slide 17): centralized orchestration (mediator) or distributed (broker).
  Both run here; `?topology=mediator` picks the mediator.
- The event queue `order-mediator.order-placed` holds the initial event. The event mediator
  `order-mediator` reads it and sends one message per step to an event channel.
- Event channels: `payment-service.charge-payment`, `kitchen-service.prepare-order`,
  `order-service.order-status`. The event processors behind them do one job each and reply.
- One place knows the flow. A declined order never reaches the kitchen: the mediator sends no PrepareOrder.
- Cost: the mediator is a central piece. Every new step means changing it.

**Show**

```bash
place_order cheap mediator
follow
M=$ID                                         # keep it for segment 6
docker compose logs order-mediator | grep $ID
place_order dear mediator
follow
docker compose logs order-mediator | grep $ID
docker compose logs kitchen-service | grep -c $ID
```

UI: **Exchanges -> canteen.mediator -> Bindings**, then **Queues**, filter `order-mediator`.

**Expect**

- Cheap order: `PENDING`, `PAID`, `READY` within 3 s. Seven log lines, from
  `[order <id>] got OrderPlaced (total 7.00): START -> WAITING_FOR_PAYMENT` to
  `[order <id>] sent OrderStatusChanged(READY) to order-service.order-status`.
- Dear order: `DECLINED` within 1 s. Four log lines; the third is
  `got PaymentResult (declined, over the campus card limit): WAITING_FOR_PAYMENT -> DECLINED`.
- The kitchen count is `0`.
- UI: type `direct`, six bindings, each routing key is the name of its one queue.

### 4. The missing piece: where does the state live? (lecture 22-23)

**Say**

- The lecture asks how processors learn, change and share the state. Its answer is a shared database:
  messages carry only ids ("no data object passing").
- Here each service owns its data. The mediator keeps the workflow state; messages carry what the next
  step needs (ChargePayment the amount, PrepareOrder the items).
- So one order's state is in three places: order-service (`PAID`), the mediator (`WAITING_FOR_KITCHEN`),
  and the ticket waiting in the kitchen's queue.
- No transaction spans services, not even "save the order, then publish". The fix for that dual write
  is a transactional outbox (LAB exercise 2).
- Cost: this mediator keeps its state in memory. A restart forgets running orders; they stay `PAID`.

**Show**

```bash
docker compose stop kitchen-service
place_order cheap mediator
status                                   # PAID: the ticket waits for the kitchen
docker compose restart order-mediator    # the mediator forgets its workflows
docker compose start kitchen-service
# talk for about 15 s, then:
status
docker compose logs order-mediator | grep $ID | tail -1
```

`order-mediator/src/main/java/com/example/canteen/mediator/OrderWorkflows.java`, lines 17-37 (the
javadoc "Where does the state live?") and line 78 (the in-memory map).

**Expect**

- `PAID` (typed within a split second it can still say `PENDING`: run it again). Each compose command
  takes 1-2 s.
- About 12 s after the start, the kitchen cooks the waiting ticket. `status` still says `PAID`, for good.
- Last log line: `WARN OrderMediator [order <id>] got OrderPrepared (cooked by <host>) for an order we
  have no workflow for: ignored`.

### 5. Broker topology: event chaining, implementation via topics (lecture 31-37)

**Say**

- No central mediator. Each event processor is an autonomous agent: it reacts to an event and can raise a
  new one. That is event chaining: OrderPlaced -> PaymentApproved -> OrderReady.
- The event broker is "dumb": the exchange `canteen.events` only matches routing keys to bindings.
- Implementation via topics (pub/sub): the routing key is the topic; the topic exchange is the topic
  manager and copies each event to every subscriber. notification-service subscribes to `#`.
- A new subscriber needs no change to any publisher (LAB step 2). The kitchen never hears of a declined
  order: it subscribes only to `payment.approved`.
- Cost: nobody knows the whole flow. "Where is order X stuck?" means following events through services.

**Show**

```bash
place_order
follow
curl -s "localhost:9004/notifications?orderId=$ID" | grep -o '"routingKey":"[^"]*"'
place_order dear
follow
docker compose logs kitchen-service | grep -c $ID
```

UI: **Exchanges -> canteen.events -> Bindings**.

**Expect**

- `PAID`, then `READY` 2-3 s later.
- Three copies, newest first: `kitchen.order-ready`, `payment.approved`, `order.placed`.
- Dear order: `DECLINED` at once; the kitchen count is `0`.
- UI: type `topic`, six bindings; `order.placed` goes to `payment-service.order-placed`, `#` to
  `notification-service.all-events`.

### 6. Mediator or broker: centralized or distributed orchestration (lecture 17)

**Say**

- Mediator: one place knows the flow and its state. A new step changes the mediator.
- Broker: the flow comes from who subscribes to what. A new subscriber changes nobody.
- A mediated order publishes nothing on `canteen.events`, so notification-service never saw it.
- Aside: Richardson (*Microservices Patterns*, ch. 4) calls these orchestration and choreography sagas.
- Cost: you pick per flow. The mediator is easier to follow; the broker is easier to extend.

**Show**

```bash
curl -s "localhost:9004/notifications?orderId=$M"; echo
```

README, section 3: the comparison table.

**Expect**

- `[]`: no notification for the mediated order from segment 3.

**Wrap-up**

- The canteen is modelled as events. The same order ran with a mediator (one place knows the flow) and
  with a broker (the flow comes from the subscriptions).
- Next video: how queues and topics work inside RabbitMQ, and what happens when things go wrong.

---

## Video 2: Queues, topics, and what makes EDA hard

Goal: the lecture's two implementation approaches in RabbitMQ, the cases you meet in practice, the summary.
Start from a fresh stack (reset above), and paste the helpers again in a new terminal.

| # | Segment | Lecture | Demo deck | Time |
|---|---|---|---|---|
| 1 | Implementation via queues and via topics | 24, 36-37 | 7-8 | 3:00 |
| 2 | The provider receives and processes later (beyond the lecture) | 5 | 9 | 2:30 |
| 3 | Several queueProcessors on one queue (beyond the lecture) | 5 | 10 | 2:30 |
| 4 | The same event twice: an idempotent queueProcessor (beyond the lecture) | 5 | 11 | 2:00 |
| 5 | Retries and the dead-letter queue (beyond the lecture) | - | 11 | 2:00 |
| 6 | Summary; RabbitMQ or Kafka (beyond the lecture) | 39-40 | 14 | 2:30 |
| | **Total** | | | **14:30** |

### 1. Implementation via queues and via topics (lecture 24, 36-37)

**Say**

- Queue model: a queue holds messages. Its queueProcessor has the business logic: a `@RabbitListener`
  method such as `Kitchen.onPaymentApproved`.
- The queueManager dequeues and calls the queueProcessor: Spring's listener container, set up under
  `listener.simple`.
- In RabbitMQ the queue model is a direct exchange with routing key = queue name: `canteen.mediator`.
- Topic model: the topic exchange `canteen.events` is the topic manager; it broadcasts each event to every
  subscriber. Each subscriber still reads its own queue: the queue model inside the topic model.
- Cost: a message sent before any queue is bound is dropped. Start consumers first (`--wait` does it).

**Show**

```bash
queue kitchen-service.payment-approved
```

- `kitchen-service/src/main/java/com/example/canteen/kitchen/Kitchen.java`, lines 58-68: a queueProcessor.
- `kitchen-service/src/main/resources/application.yml`, lines 13-26: the queueManager's settings.
- UI: **Exchanges -> canteen.mediator -> Bindings**, then **canteen.events -> Bindings**, then **Queues**.

**Expect**

- `"consumers":1` and `"messages":0`. Right after a fresh start it can print nothing: wait 5 s, repeat.
- UI: `canteen.mediator` is `direct`, each key reaches one queue. `canteen.events` is `topic`;
  `order.placed` reaches two queues (`payment-service.order-placed`, and `notification-service.all-events`
  through `#`). Queues: 12 queues plus 12 `.dlq` queues.

### 2. The provider receives and processes later (beyond the lecture, slide 5)

**Say**

- Beyond the lecture: what if the provider is down? The requester still fires and forgets.
- The queue is durable: PaymentApproved events wait in `kitchen-service.payment-approved`.
- order-service and payment-service keep working: the orders reach `PAID`.
- In the REST canteen, the same outage (menu-service down) makes the order call answer `503`.
- Cost: the work is late and the customer is not told why. Someone must watch queue lengths.

**Show**

```bash
docker compose stop kitchen-service
IDS=(); for i in 1 2 3; do place_order >/dev/null; IDS+=("$ID"); done
status "${IDS[@]}"
queue kitchen-service.payment-approved   # wait 5 s first: RabbitMQ refreshes its numbers every 5 s
docker compose start kitchen-service
# talk for about 15 s, then:
status "${IDS[@]}"
```

UI: **Queues -> kitchen-service.payment-approved**: *Ready* 3 while the kitchen is down.

**Expect**

- Three ids, all `PAID` (`PENDING` if typed within a split second: run it again).
- `"consumers":0` and `"messages":3`. Asked too early, it still shows the old `"consumers":1`, `"messages":0`.
- The kitchen starts in about 10 s and works through the queue; all three are `READY` about 14 s after
  the start.

### 3. Several queueProcessors on one queue (beyond the lecture, slide 5)

**Say**

- Beyond the lecture: "anywhere" taken further. Three kitchen instances read the same queue.
- RabbitMQ gives each message to exactly one of them: each order is cooked once, and the work is shared.
- `prefetch: 1` means an instance takes a new ticket only when the last one is done.
- Different services each get a copy (own queues); instances of one service share (one queue).
- Cost: the order of processing is no longer fixed. And the mediator cannot scale this way: its state is
  in memory, so run one.

**Show**

```bash
docker compose up -d --wait --scale kitchen-service=3 kitchen-service
queue kitchen-service.payment-approved   # wait 5 s first
T=$(date +%s)
IDS=(); for i in 1 2 3 4 5 6; do place_order >/dev/null; IDS+=("$ID"); done
status "${IDS[@]}"                       # wait about 8 s first
docker compose logs --since $T kitchen-service | grep "is ready"
docker compose up -d --wait --scale kitchen-service=1 kitchen-service
```

UI: **Queues -> kitchen-service.payment-approved -> Consumers**: three. **Connections**: three kitchens.

**Expect**

- Scaling up takes 12-17 s (it waits until the new instances are healthy). Then `"consumers":3`.
- After about 8 s all six are `READY`.
- Six lines, two per instance, e.g. `kitchen-service-2 | ... Order <id> is ready, cooked by kitchen
  instance <host> in 2581 ms`. The prefix and the host differ per instance.
- Scaling back takes 2-3 s.

### 4. The same event twice: an idempotent queueProcessor (beyond the lecture, slide 5)

**Say**

- Beyond the lecture: RabbitMQ delivers "at least once". After a crash or a lost acknowledgement, the
  same message comes again.
- payment-service remembers the `eventId`s it processed and ignores repeats, so it charges once.
- order-service is idempotent another way: an order only moves forward (`Order.canMoveTo`).
- The publisher is `curl`, through RabbitMQ's HTTP API; a Java service processes the event. That is the
  lecture's heterogeneous environments (slide 5).
- Cost: every consumer needs its own duplicate check. Here the ids are in memory and lost on restart.

**Show**

```bash
EV='{"eventId":"e-42","eventType":"OrderPlaced","occurredAt":"2026-01-01T12:00:00Z","orderId":"o-42","customerName":"Echo","items":[],"total":4.00}'
publish order.placed "$EV"
publish order.placed "$EV"
docker compose logs payment-service | grep e-42
```

`payment-service/src/main/java/com/example/canteen/payment/PaymentService.java`, lines 95-112 (`onlyOnce`).

**Expect**

- `{"routed":true}` twice.
- Two log lines: `Payment APPROVED for order o-42 (total 4.00) [OrderPlaced e-42]` and
  `Duplicate OrderPlaced e-42 for order o-42 ignored (already processed)`.
- For a retake without a reset, use `e-43`: payment-service still remembers `e-42`.

### 5. Retries and the dead-letter queue (beyond the lecture)

**Say**

- Beyond the lecture: what if a queueProcessor cannot process a message?
- A failure that may go away (a bug, a database that is briefly down) is retried: 3 attempts, 1 s then
  2 s apart.
- A message that can never work (no `orderId`, not JSON) skips the retries. RabbitMQ moves it to the
  dead-letter queue `<queue>.dlq`, and the queue keeps flowing.
- The `x-death` header says which queue rejected it and why.
- Cost: someone must read the DLQ and replay or drop each message (LAB exercise 5).

**Show**

```bash
queue payment-service.order-placed.dlq
publish order.placed '{"eventId":"poison-1","eventType":"OrderPlaced","customerName":"Mallory","total":5.00}'
publish order.placed 'this is not json'
queue payment-service.order-placed.dlq   # wait about 10 s first
```

- `payment-service/src/main/resources/application.yml`, lines 13-23: the retry settings.
- UI: **Queues -> payment-service.order-placed.dlq -> Get messages** (Ack mode "Nack message requeue
  true", so they stay) -> **Get Message(s)**.

**Expect**

- `"messages":0`, then `{"routed":true}` twice, then `"messages":2` (it took 7 to 10 s to show).
- payment-service logs `WARN RejectAndDontRequeueRecoverer Retries exhausted ...` at once, with no 1 s or
  2 s wait: that is Spring's wording for "rejected", not a sign of retries.
- UI: two messages, the Mallory JSON and `this is not json`. Each `x-death` says
  `queue: payment-service.order-placed`, `reason: rejected`, `count: 1`.

### 6. Summary; RabbitMQ or Kafka (lecture 39-40)

**Say**

- The lecture's summary: the system is modelled as events, and events are processed asynchronously.
- Two models, mediator and broker; two implementation approaches, queue model and topic model. All four
  run here (README, section 5).
- Beyond the lecture, RabbitMQ: a broker with queues. A consumer acknowledges a message and it is gone.
  Routing, acknowledgements and dead-lettering are built in.
- Kafka: a log split into partitions. Consumers keep an offset; messages stay and can be replayed.
  Strong for high-volume event streams and replay; more to run and to learn.
- Cost: each case in this video needed extra work (durable queues, duplicate checks, a DLQ, polling).
  That is the price of decoupling.

**Show**

```bash
scripts/demo.sh
```

**Expect**

- Seven lessons, each with `OK:` lines. It takes about 65 s and ends with `PASS: all seven lessons worked.`

**Wrap-up**

- The lecture's two approaches are two RabbitMQ exchange types. The cases beyond the lecture (a provider
  down, many instances, duplicates, bad messages) are what real systems add on top.
- Try it yourself: LAB steps 1-5. Exercise 6 models the lecture's exam evaluation (slides 25-30, 38)
  with the broker topology.

After the last take: `docker compose down -v`.

---

## If something goes wrong

- **`grep: Invalid range end`.** You typed `grep "[order <id>]"`: the brackets are a regex. Use `grep $ID`.
- **`queue` or the UI still shows the old number.** RabbitMQ refreshes its statistics every 5 s. Wait,
  repeat.
- **`place_order: command not found`, or `$ID` is empty.** A new terminal: run `bash`, paste the helpers.
- **The kitchen is still stopped or at 3 instances after a broken take.**
  `docker compose up -d --wait --scale kitchen-service=1 kitchen-service`.
- **`PRECONDITION_FAILED - inequivalent arg` at startup, or a port (9001, 9004, 5672, 15672) is taken.**
  `docker compose down -v` and start again; stop whatever else uses the port.
