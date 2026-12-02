# CLAUDE.md

Home assignment: Sports Betting Settlement Trigger Service (Kafka + RocketMQ). Spring Boot 4.1.3, Java 21, Maven.

## Flow
`POST /api/v1/event-outcomes` → `EventOutcomeService` → Kafka `event-outcomes` (key = eventId) →
`KafkaEventOutcomeConsumer` → `SettlementTriggerService` (PENDING bets of the event, H2, keyset-paged by `betting.settlement.page-size`) →
`RocketMQBetSettlementProducer` → RocketMQ `bet-settlements` → `RocketMQBetSettlementConsumer` →
`BetSettlementService` → `Bet.settle(...)` (WON / LOST).

## Layout (`src/main/java/com/sportsbook/settlement`, layer-first, as requested by the user)
- `controller/` — `EventOutcomeController` (the only endpoint). Entities are never exposed.
- `service/` — `EventOutcomeService`, `SettlementTriggerService`, `BetSettlementService`
- `model/` — `Bet` (settlement rule + `@Version`), `BetStatus`;  `repository/` — `BetRepository`
- `dto/request|message/` — `EventOutcomeRequest`, `EventOutcomeMessage`, `BetSettlementMessage`
- `messaging/kafka|rocketmq/` — producers and consumers. Only these classes touch Kafka/RocketMQ APIs.
  `RocketMQBetSettlementProducer` also holds the explicit `mock-rocketmq` fallback (log + settle in-process).
- `config/` (Kafka topics + error handler, RocketMQ properties, demo seeder), `exception/` (domain exceptions + `GlobalExceptionHandler`, RFC 9457)

## Commands
- Infra: `docker compose up -d` (Kafka, RocketMQ, one-shot topic init). App: `mvn spring-boot:run`.
- Fallback without RocketMQ: `-Dspring-boot.run.profiles=mock-rocketmq`.
- Tests: `mvn clean test`. Two tests need Docker (Testcontainers). On this Mac:
  `export DOCKER_HOST=unix://$HOME/.docker/run/docker.sock TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock`
  (`/var/run/docker.sock` points to another user's Docker; Docker Desktop must be running).

- Swagger UI `/swagger-ui.html` (springdoc, `config/OpenApiConfig`). Keep it minimal: no `@Operation`/`@Schema` clutter.

## Rules
- Scope is the assignment's use cases. Bets are seeded; there is no bet API. Ids (`userId`, `eventId`, `eventMarketId`, `eventWinnerId`) are `Long`.
- Publish failures must be thrown, never swallowed or fire-and-forget (Kafka redelivery depends on it).
- Settlement must stay idempotent: only `PENDING` bets are matched and `Bet.settle` never changes a settled bet.
- Never swallow exceptions silently: transient failures propagate (Kafka retry/DLT, RocketMQ redelivery); only
  unparseable payloads are dropped, and they are logged at ERROR.
- Do not claim exactly-once. Keep the README's reliability section accurate with any behaviour change.
- Do not add Redis, Kubernetes, CQRS, event sourcing, distributed transactions or a transactional outbox.
- Do not put an `application.yml` in `src/test/resources` (it shadows the main one); use `@SpringBootTest(properties=...)`.
- Test classes are named `*Test` (Surefire skips `*IT`). Constructor injection via Lombok `@RequiredArgsConstructor`; logging via `@Slf4j` (`log`), never a hand-written Logger. Write an explicit constructor only when needed (e.g. `RocketMQBetSettlementProducer`). English code and comments.
- Commit / push only when asked. Never commit secrets.
