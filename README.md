# Sports Betting Settlement Trigger Service

A single Spring Boot application that simulates sports-betting event-outcome handling and bet settlement over
**Kafka** and **RocketMQ**.

```
POST /api/v1/event-outcomes
        │ 202 once Kafka acknowledged
        ▼
Kafka topic "event-outcomes"  (key = eventId)
        │
        ▼  KafkaEventOutcomeConsumer ── bad payload ──▶ "event-outcomes.DLT"
SettlementTriggerService: find PENDING bets of the event (H2)
        │ one BetSettlementMessage per bet (read in pages)
        ▼
RocketMQ topic "bet-settlements"  (message key = betId)
        │
        ▼  RocketMQBetSettlementConsumer
BetSettlementService (transactional, idempotent): Bet.settle(...) → WON / LOST
```

| Requirement | Class |
|---|---|
| API publishing an outcome to Kafka | `controller/EventOutcomeController` → `service/EventOutcomeService` → `messaging/kafka/KafkaEventOutcomeProducer` |
| Kafka consumer on `event-outcomes` | `messaging/kafka/KafkaEventOutcomeConsumer` |
| Match the outcome to bets | `service/SettlementTriggerService` |
| RocketMQ producer to `bet-settlements` | `messaging/rocketmq/RocketMQBetSettlementProducer` |
| RocketMQ consumer on `bet-settlements` | `messaging/rocketmq/RocketMQBetSettlementConsumer` → `service/BetSettlementService` |
| In-memory database | H2 + Spring Data JPA (`repository/BetRepository`, `model/Bet`) |

## Package structure (`com.sportsbook.settlement`)

```
SettlementApplication
controller/   EventOutcomeController
service/      EventOutcomeService, SettlementTriggerService, BetSettlementService
model/        Bet, BetStatus
repository/   BetRepository
dto/          request/EventOutcomeRequest,
              message/EventOutcomeMessage, message/BetSettlementMessage
messaging/    kafka/{KafkaEventOutcomeProducer, KafkaEventOutcomeConsumer}
              rocketmq/{RocketMQBetSettlementProducer, RocketMQBetSettlementConsumer}
config/       KafkaConfig, RocketMQConfig, OpenApiConfig, DemoDataSeeder
exception/    MessagePublishException, InvalidEventOutcomeException, GlobalExceptionHandler
```

## Stack (versions checked against each other)

| | |
|---|---|
| Java | 21 (built with `--release 21`; also runs on newer JDKs) |
| Spring Boot | 4.1.3 (Spring Framework 7.0, Spring Kafka 4.1, Hibernate 7, Jackson 3, H2 2.x) |
| RocketMQ client | `rocketmq-spring-boot-starter` 2.3.6 (RocketMQ client 5.3.2) |
| Docker images | `apache/kafka:4.0.0`, `apache/rocketmq:5.3.2` |
| API docs | springdoc-openapi 3.2.1 (Swagger UI) |
| Boilerplate | Lombok (`@Slf4j`, `@RequiredArgsConstructor`) |
| Tests | JUnit 5, Mockito, Testcontainers 2.0.5 |

`rocketmq-spring-boot-starter` was written for Spring Boot 3. Its compatibility with Boot 4 was checked by sending and
consuming a message against a real broker, and it is covered by `FullStackRocketMqTest`.

## Run it

Requirements: JDK 21+, Maven 3.9+, Docker.

```bash
docker compose up -d          # Kafka, RocketMQ name server + broker, and a one-shot topic creation job
mvn spring-boot:run           # app on http://localhost:8080
```

`docker compose ps -a` should show `rocketmq-init` as `Exited (0)`: it creates the `bet-settlements` topic so the
consumer can subscribe immediately.

Five demo bets are seeded at start-up:

| Bet | Event | Picked winner | State | After outcome event `1` / winner `101` |
|---|---|---|---|---|
| 1 | 1 | 101 | PENDING | **WON** |
| 2 | 1 | 102 | PENDING | **LOST** |
| 3 | 1 | 101 | PENDING | **WON** |
| 4 | 1 | 102 | LOST (already settled) | unchanged |
| 5 | 2 | 103 | PENDING | unchanged (unrelated event) |

### Try it

```bash
# 1. publish the outcome: winner 101 wins event 1
curl -i -X POST localhost:8080/api/v1/event-outcomes -H 'Content-Type: application/json' \
  -d '{"eventId":1,"eventName":"Team A vs Team B","eventWinnerId":101}'
# HTTP/1.1 202   {"eventId":1,"eventName":"Team A vs Team B","eventWinnerId":101}

# 2. watch the application log (settlement is asynchronous; it took about a second in local runs):
#    Settled bet 1 (user 1, amount 10.00) as WON
#    Settled bet 2 (user 2, amount 25.00) as LOST
#    Bet 4 is already settled, so it is not selected; bet 5 belongs to another event

# validation error -> 400 with field errors
curl -i -X POST localhost:8080/api/v1/event-outcomes -H 'Content-Type: application/json' -d '{"eventId":0}'
```

**Swagger UI:** http://localhost:8080/swagger-ui.html (spec: `/v3/api-docs`) lets you call
`POST /api/v1/event-outcomes` from the browser. It is a convenience for this demo; disable it with
`springdoc.api-docs.enabled=false` and `springdoc.swagger-ui.enabled=false` before real use.

Stop everything with `docker compose down -v` (and Ctrl+C for the app). Data is in memory and is lost on restart.

### Without RocketMQ (fallback)

If you cannot run a RocketMQ broker, use the mock profile. It only needs Kafka (`docker compose up -d kafka`):

```bash
mvn spring-boot:run -Dspring-boot.run.profiles=mock-rocketmq
```

`RocketMQBetSettlementProducer` then **logs** the message (`[MOCK RocketMQ] would send to bet-settlements: ...`) and
hands it to the same `BetSettlementService` in-process, so bets still settle. The RocketMQ auto-configuration and the
consumer are switched off in this profile. The mock is chosen only by this explicit profile, never as a silent fallback.

## API

| Method & path | Result |
|---|---|
| `POST /api/v1/event-outcomes` body `{eventId, eventName, eventWinnerId}` (`eventId` and `eventWinnerId` positive numbers, `eventName` non-blank) | `202` after Kafka acks; `400` validation / malformed JSON; `503` if Kafka did not ack |

Errors are RFC 9457 problem documents, e.g.
`{"title":"Validation error","status":400,"detail":"Request validation failed","errors":{"eventId":"must be greater than 0"}}`.
Bets are only seeded and settled; there is no API to read or create them (results are visible in the log).

## Tests

```bash
mvn clean test
```

* **Unit / slice tests** (no Docker): `Bet` rules, services (Mockito), controllers (`@WebMvcTest`), producers and
  consumers, repository + optimistic locking (`@DataJpaTest`).
* **`KafkaFlowMockRocketMqTest`** (Docker): real Kafka via Testcontainers + the mock fallback. Covers
  settle-only-this-event, an already-settled bet staying unchanged, a conflicting replay, and an unreadable message
  landing on the dead-letter topic.
* **`FullStackRocketMqTest`** (Docker): real Kafka **and** real RocketMQ (name server + broker) in containers, the
  whole flow end to end.

The two Docker tests need a running Docker daemon and roughly 1 GB of free memory for the RocketMQ broker. On Docker
Desktop for macOS with a non-default socket you may need
`export DOCKER_HOST=unix://$HOME/.docker/run/docker.sock TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock`.

## Design and assumptions

* **Scope:** single-event bets only. The winner id alone settles a bet, so `eventMarketId` does not take part in
  settlement. No payouts, wallets, odds, accumulators, void or resettlement.
* **Outcomes are final.** Only `PENDING` bets are ever selected, and `Bet.settle(...)` returns `false` without changing
  anything on a settled bet. A later, conflicting outcome for the same event therefore changes nothing.
* **Domain logic in the entity:** `Bet.settle` is the only way to change a status. `BigDecimal` for money,
  `@Version` for optimistic locking.
* **Messaging isolation:** services talk to the broker only through `KafkaEventOutcomeProducer` and
  `RocketMQBetSettlementProducer`; nothing else imports Kafka or RocketMQ classes. Messages are immutable records
  (`EventOutcomeMessage`, `BetSettlementMessage`).
* **Ids are numbers (`Long`):** `userId`, `eventId`, `eventMarketId` and `eventWinnerId` are positive numbers. A
  non-numeric id is rejected with `400` at the API, and an unreadable Kafka message goes to the dead-letter topic.
* **Unknown event:** there is no events table, so any `eventId` is accepted; if no pending bets exist it is logged and
  nothing is sent.

### Reliability: what is and is not guaranteed

This is **at-least-once** delivery with idempotent consumers. It is **not** exactly-once.

* **Kafka publish:** the API waits for the broker ack and returns `503` otherwise. Messages are keyed by `eventId`, so
  all messages of an event are ordered within a partition.
* **Kafka consume:** the offset is committed per record, only after the listener returns. Failures are retried with
  exponential back-off (1s, 2s, 4s, ... up to 5 retries), then parked on `event-outcomes.DLT`. Unreadable payloads
  skip the retries and go straight to the DLT (tested). Parked messages need a manual replay.
* **Paged database read:** pending bets are read page by page (`betting.settlement.page-size`, default 500) with
  keyset pagination (`id > lastId`), never all at once. Offset paging would skip bets, because consumers settle bets,
  and so shrink the PENDING set, while paging is still running. Messages are still sent one by one with
  `syncSend`, so a failed send throws at once and makes Kafka redeliver the outcome. A very large event must still be
  processed within Kafka's `max.poll.interval.ms` (5 minutes by default).
* **Partial publishing (known limitation):** matching publishes one message per bet. If RocketMQ fails after some
  messages were sent, the exception makes Kafka redeliver the outcome. The next pass only sees bets that are still
  `PENDING`, so nothing is lost, but a message that was sent and not yet settled can be sent twice. There is no
  transactional outbox (out of scope), so a crash between "bet found" and "command sent" is also covered only by this
  redelivery.
* **Duplicate messages:** settlement runs in one transaction per command and is a no-op for a settled bet.
* **Concurrent settlement of one bet:** the `@Version` check makes one commit fail with an optimistic-locking
  exception (tested at repository level). It is intentionally not swallowed: the RocketMQ consumer fails and the
  message is redelivered (the consumer is configured for 5 retries, after which RocketMQ moves it to its standard
  `%DLQ%bet-settlement-consumer` queue; that broker behaviour is not covered by a test). The retry finds the bet
  already settled.
* **Unreadable RocketMQ payloads** are logged at `ERROR` and dropped, since redelivery cannot fix them. Messages for
  an unknown bet id are logged at `WARN` and dropped for the same reason.
* A brand-new RocketMQ consumer group starts from the latest offset, so a message published before its first
  start is not seen. (The integration test waits for the consumer to be live; in production, groups exist before traffic.)

### Production considerations

Not done here, on purpose: a transactional outbox between the database and the brokers, DLT/DLQ replay tooling and
alerting, schema versioning for messages, a real database with migrations, authentication on the API, metrics and
tracing, multiple broker nodes and partitions sized for load, and a settlement-result event for downstream services.
