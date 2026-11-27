# The EDA lecture, slide by slide

This table walks through the course's EDA lecture (42 slides) in order. For each slide it says what the
idea means in this repo and what to show in class: a file, a command, or a view in the RabbitMQ UI
(<http://localhost:15672>, guest / guest, local only).

Before class: `./mvnw -q package -DskipTests && docker compose up -d --build --wait`. "Lesson N" means
lesson N of `scripts/demo.sh` (README, section 4). "Step N" means a step of [LAB.md](LAB.md).

| # | Slide | What it means here | Show in class |
|---|---|---|---|
| 1 | Title (reference: Richards, *Software Architecture Patterns*) | A runnable EDA, using Richards' words | `README.md`, top; `docker compose ps` |
| 2 | Outline | The README follows the same outline; the exam-evaluation part is a lab exercise | README contents; LAB exercise 6 |
| 3 | Section: Introduction | | README, section 1 |
| 4 | Introduction | Events are central; requirements are states and state changes; events trigger handlers. An order's status changes only when an event arrives; a handler is a `@RabbitListener` method | `OrderStatus.java`, `OrderEventListener.java` |
| 5 | Key characteristics | Fire and forget = `202 Accepted`; receive and process anytime = durable queues; anywhere = any instance; decoupled = publishers know only exchange + routing key; heterogeneous = `curl` publishes, Java processes | README, section 1 table; lesson 3 (stop the kitchen); lesson 5 (`curl` publisher) |
| 6 | Internet banking example | A slow job (query, PDF, e-mail) that the user should not wait for | LAB step W, the story |
| 7 | How EDA works for this example | One event type, one queue `annual-statement`, one handler `sendStatement()` | LAB steps W2 to W6; UI: Queues -> annual-statement, *Ready* while the handler is stopped |
| 8 | Section: Event modeling | | README, section 2 |
| 9 | Event modeling, basic concepts 1 | Object, state, action, event | README, section 2, first table: `Order`, `OrderStatus`, listener methods, `events/` records |
| 10 | Event modeling, basic concepts 2 | An object moves between states through actions | README, the `stateDiagram-v2` of the order |
| 11 | Event-driven model: the SEA model | State, Event, Action as three separate things | README, section 2; `Order.java` javadoc |
| 12 | Key architecture principles | Actions never invoke actions; actions handle events; actions fire events; events invoke actions | README, "The key principles, in the code"; the SEA comment on any listener, e.g. `Kitchen.onPaymentApproved`; `grep -rE "RestClient\|RestTemplate\|WebClient" */src/main` finds nothing |
| 13 | Example: modeling assessments (lists) | Lists of states, actions and events for one module | README, "Event names, two ways" |
| 14 | Example: state diagram | States as nodes, actions on the arrows | README, the order's state diagram |
| 15 | Example: the TRIGGER / STATE / EVENT / REACTION table | The same table for the canteen, with real method names | README, "The SEA table: broker topology" and "...: mediator topology" |
| 16 | Section: Event handling | | README, section 3 |
| 17 | Event handling topologies | Centralised (mediator) vs distributed (broker) orchestration. Both run here, chosen per order | README, section 3 comparison table; `POST /orders` vs `POST /orders?topology=mediator` |
| 18 | Section: Mediator topology | | README, section 3.1 |
| 19 | Mediator topology | One mediator orchestrates the steps | `order-mediator/.../OrderMediator.java`; `docker compose logs order-mediator` |
| 20 | Mediator topology, basic concepts | Event queue, event mediator, event channels, event processors | README, section 3.1 first table; UI: Exchanges -> canteen.mediator -> Bindings |
| 21 | Mediator topology (diagram) | The same shape for the canteen | README, section 3.1 flowchart |
| 22 | The missing piece | How do processors know, change and share the state? | `OrderWorkflows.java` javadoc; README, "The missing piece" |
| 23 | Shared database approach | The lecture's answer: shared tables, messages carry only ids. This repo uses event-carried state instead (database per service); the README compares the two fairly | README, the "Event-carried state vs shared database" table |
| 24 | Implementation via queues | Queue, queueProcessor (business logic), queueManager (dequeues and calls it) | README, section 3.4: queueProcessor = `@RabbitListener` method, queueManager = `SimpleMessageListenerContainer`; `application.yml` `listener.simple` |
| 25 | Example: exam evaluation (the flow) | A bigger mediated flow, used again on slide 38 | LAB exercise 6 |
| 26 | Implementation via event queues (exam evaluation) | Two mediators and seven queues. Ours: one mediator, one event queue, three channels, two reply queues | README, section 3.1 flowchart; UI: Queues, filter `order-mediator` |
| 27 | Mediator pseudo code: evaluate exam | Dequeue the initial event, enqueue the next steps. Spring's container does the loop; we write only the body | `OrderMediator.onOrderPlaced` + `OrderWorkflows.start` |
| 28 | Mediator pseudo code: evaluate paper | Route each answer to a queue by its type. Ours routes each step to its processor's channel | `OrderWorkflows.paymentResult` (approved -> kitchen, declined -> stop) |
| 29 | Handler pseudo code | A processor dequeues one id and runs normal business logic | `ChargePaymentListener.onChargePayment` -> `PaymentService.charge`; `Kitchen.onPrepareOrder` |
| 30 | Mediator pseudo code: mark sheet, rank list | The final steps of the flow | `OrderWorkflows.orderPrepared` -> READY; lesson 7 step log |
| 31 | Section: Broker topology | | README, section 3.2 |
| 32 | Broker topology | No mediator; processors are autonomous; the broker is "dumb" | the default flow; each service's `MessagingConfig.topology()` binds only what it wants; RabbitMQ only matches keys |
| 33 | Broker topology, basic concepts | Event broker, channels, queue, processors that raise new events: event chaining | `PaymentService.handle` publishes PaymentApproved; `Kitchen.onPaymentApproved` publishes OrderReady |
| 34 | Broker topology (diagram) | The same shape for the canteen | README, section 3.2 flowchart |
| 35 | Example (broker topology diagram) | Each processor reacts and publishes; several react to one event | README, section 3.2 sequence diagram; lesson 1 |
| 36 | Implementation via topics | Publishers, topics, subscribers: pub/sub | UI: Exchanges -> canteen.events -> Bindings (topic exchange, routing keys as topics) |
| 37 | Pub/sub design | The topic manager copies each message to every subscriber | lesson 1: notification-service gets its own copy (`#`); lesson 7 prints which queues `order.placed` reaches |
| 38 | Example: exam evaluation with the broker model? | The open question | LAB exercise 6; answer sketch in [INSTRUCTOR_NOTES.md](INSTRUCTOR_NOTES.md) |
| 39 | Section: Summary of EDA | | README, section 5 |
| 40 | Summary | Events, asynchronous processing; two models; two implementation approaches | README, section 5: the four parts and the 2 x 2 table; run `scripts/demo.sh` end to end |
| 41 | Section: Going forward | | |
| 42 | Looking ahead (layered, event-driven, microkernel, microservices) | The next styles. The companion repo builds the same canteen as REST microservices | [microservices-demo](https://github.com/pradyunuydarp/microservices-demo); compare lesson 3 (kitchen down) with a REST call chain |

## A 15-minute live demo that follows the slides

1. Slides 4-5: place an order (`requests.http`, request 1), show `202 Accepted`, poll it. Stop the
   kitchen, place another, show it wait in the queue, start the kitchen.
2. Slides 9-15: open the README's state diagram and SEA table next to `OrderEventListener.java`.
3. Slides 19-24: `POST /orders?topology=mediator`, then `docker compose logs order-mediator | grep <id>`.
   Open `OrderWorkflows.java` and point at the javadoc on "where does the state live".
4. Slides 32-37: UI, Exchanges: `canteen.events` (topic, fan-out) next to `canteen.mediator` (direct,
   one queue per key). Show `curl localhost:9004/notifications` for a broker order and a mediated one.
5. Slide 40: run lesson 7 of `scripts/demo.sh` (or the whole script) and read its output aloud.
