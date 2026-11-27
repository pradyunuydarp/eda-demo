# Guide for coding agents (and humans)

A teaching boilerplate: an event-driven campus canteen. Four Spring Boot 4.2 services (Java 21) talk
only through RabbitMQ. Keep it small and readable; it is read by students.

## Layout

- `pom.xml`: parent POM (Spring Boot 4.2.0 parent), modules below. Maven Wrapper: `./mvnw`.
- `order-service/` (HTTP 9001), `payment-service/`, `kitchen-service/`, `notification-service/` (HTTP 9004).
  Code in `src/main/java/com/example/canteen/<service>/`; event records in `events/`;
  RabbitMQ setup in `MessagingConfig.java`; settings in `src/main/resources/application.yml`.
- `docker-compose.yml`: RabbitMQ 4 (5672, UI 15672) + the services. One `Dockerfile` per service copies
  `target/<service>.jar`.
- `scripts/demo.sh`: the six lessons with assertions; must end with `PASS`.
- `requests.http`, `README.md`, `docs/LAB.md`: teaching material. Update them when behaviour changes.

## Commands

```bash
./mvnw verify                        # all tests; the Testcontainers test is skipped without Docker
./mvnw -q package -DskipTests        # build jars (needed before docker compose build)
docker compose up -d --build --wait  # start everything
scripts/demo.sh                      # prove it works end to end
docker compose down -v               # stop and delete broker data
```

Before saying a change works: `./mvnw verify`, and for anything touching messaging or a flow, the
demo against a fresh stack. Report the real output.

## Rules

- Services share no code. Each has its own `MessagingConfig` and its own event records. No common module.
- One topic exchange `canteen.events`. Routing keys `<who>.<what>` (`order.placed`, `payment.approved`, ...).
- The consumer owns its queue: it declares `<service>.<event>` + binding + `<queue>.dlq` via
  `queueWithDeadLetterQueue`. Publishers only know exchange + routing key.
- Events are records starting with `eventId, eventType, occurredAt, orderId`. No `__TypeId__` header;
  the listener parameter type decides the target type. Read only the fields you need.
- Malformed events: throw `AmqpRejectAndDontRequeueException` (no retry, straight to the DLQ).
  Other failures are retried (3 attempts) and then dead-lettered.
- Consumers must be idempotent (processed ids or a forward-only state machine).
- Changing queue arguments breaks existing brokers (`PRECONDITION_FAILED`): mention `docker compose down -v`.
- Verify Boot 4 / Spring AMQP 4 / Jackson 3 APIs against what compiles; Boot 3 knowledge is often wrong
  (e.g. the starter is `spring-boot-starter-rabbitmq`, retry property is `max-retries`).
- Tests: pure unit tests for rules, a mocked `AmqpTemplate` for publishers/listeners. Don't weaken tests.
- Docs: simple words, short sentences. No secrets; guest/guest is the local-dev default only.
- Commits: imperative subject, one concern per commit.
