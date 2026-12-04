# Guide for coding agents (and humans)

A teaching boilerplate: an event-driven campus canteen. Four Spring Boot 4.2 services (Java 21) and an
event mediator talk only through RabbitMQ. The same order flow runs in two topologies: broker (default,
choreography) and mediator (`POST /orders?topology=mediator`, orchestration). The course's EDA lecture is
the primary source: the docs follow its outline and use its terms (event queue, event mediator, event
channel, event processor, queueProcessor, topic manager); where a book differs, the lecture wins. Richards'
*Software Architecture Patterns* is the lecture's own reference; Richardson's *Microservices Patterns* is
only a cross-reference. Keep it small and readable; it is read by students.

## Layout

- `pom.xml`: parent POM (Spring Boot 4.2.0 parent), modules below. Maven Wrapper: `./mvnw`.
- `order-service/` (HTTP 9001), `payment-service/`, `kitchen-service/`, `notification-service/` (HTTP 9004),
  `order-mediator/` (the event mediator; no host port, 9006 inside the container for health).
  Code in `src/main/java/com/example/canteen/<service>/` (`mediator` for order-mediator); event records in
  `events/`; RabbitMQ setup in `MessagingConfig.java`; settings in `src/main/resources/application.yml`.
- order-mediator: `OrderWorkflows` is the pure workflow (state + decisions, unit-tested without mocks);
  `OrderMediator` holds the `@RabbitListener`s and does the sending.
- `docker-compose.yml`: RabbitMQ 4 (5672, UI 15672) + the services. One `Dockerfile` per service copies
  `target/<service>.jar`.
- `scripts/demo.sh`: the seven lessons with assertions (1-6 broker topology, 7 mediator topology); must
  end with `PASS`.
- `requests.http`, `README.md`, `docs/LAB.md`, `docs/SLIDES.md` (slide-by-slide map of the EDA lecture),
  `docs/INSTRUCTOR_NOTES.md`, `docs/VIDEO.md` (scripts for the two demo videos): teaching material.
  Update them when behaviour changes. Don't name the lecturer and don't copy slide text; refer to slide
  numbers and titles. Never commit slide files.

## Commands

```bash
./mvnw verify                        # all tests; the Testcontainers test is skipped without Docker
./mvnw -q package -DskipTests        # build the five jars (needed before docker compose build)
docker compose up -d --build --wait  # start everything
scripts/demo.sh                      # prove it works end to end (seven lessons)
docker compose logs order-mediator   # the mediator's step log: grep <id>
docker compose down -v               # stop and delete broker data
```

Before saying a change works: `./mvnw verify`, and for anything touching messaging or a flow, the
demo against a fresh stack. Report the real output.

## Rules

- Services share no code. Each has its own `MessagingConfig` and its own event records. No common module.
- Broker topology: one topic exchange `canteen.events`. Routing keys `<who>.<what>` (`order.placed`,
  `payment.approved`, ...).
- Mediator topology: one direct exchange `canteen.mediator`. Point-to-point channels: the routing key is
  the queue name (`payment-service.charge-payment`), declared by its consumer with
  `channelWithDeadLetterQueue`. Requests carry `reply_to` = `canteen.mediator/<reply queue>`; processors
  reply there (`Address`) and publish nothing on `canteen.events` in this topology. The mediator keeps
  workflow state in memory: run one instance. Mediator request ids are `<orderId>:<Type>` so repeats are
  recognisable.
- The consumer owns its queue: it declares `<service>.<event>` + binding + `<queue>.dlq` via
  `queueWithDeadLetterQueue`. Publishers only know exchange + routing key.
- Events are records starting with `eventId, eventType, occurredAt, orderId`. No `__TypeId__` header;
  the listener parameter type decides the target type. Read only the fields you need.
- Malformed events: throw `AmqpRejectAndDontRequeueException` (no retry, straight to the DLQ).
  Other failures are retried (3 attempts) and then dead-lettered.
- Consumers must be idempotent (processed ids or a forward-only state machine).
- Every `@RabbitListener` method has a short SEA comment: which event invokes it, which event it fires,
  and that it never calls another action. Keep the README's SEA tables (section 2) in sync.
- Changing queue arguments breaks existing brokers (`PRECONDITION_FAILED`): mention `docker compose down -v`.
- Verify Boot 4 / Spring AMQP 4 / Jackson 3 APIs against what compiles; Boot 3 knowledge is often wrong
  (e.g. the starter is `spring-boot-starter-rabbitmq`, retry property is `max-retries`).
- Tests: pure unit tests for rules, a mocked `AmqpTemplate` for publishers/listeners. Don't weaken tests.
- Docs: simple words, short sentences. No secrets; guest/guest is the local-dev default only.
- Commits: imperative subject, one concern per commit.
