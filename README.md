# Sporty Live Tracker

A Spring Boot microservice that tracks live sports events and publishes score updates to Kafka.

## Architecture

```
POST /events/status
        │
        ▼
EventSchedulerService
  ConcurrentHashMap<eventId, ScheduledFuture>
        │
        ├── on LIVE    → scheduleWithFixedDelay(ScorePollingTask, 0, 10s)
        └── on NOT_LIVE → future.cancel(false)

ScorePollingTask (per event, every 10s)
        ├── ScoreApiClient  → GET /scores/{eventId}
        └── ScoreEventPublisher → KafkaTemplate → topic: score-updates
```

## Setup & Run

### Prerequisites
- Java 21
- Maven 3.9+
- Docker & Docker Compose

### 1. Start infrastructure

```bash
docker-compose up -d
```

This starts:
- **Kafka** (KRaft mode, no Zookeeper) on `localhost:9092`
- **WireMock** (mock score API) on `localhost:8089`

Wait for services to be healthy:
```bash
docker-compose ps
```

### 2. Run the application

```bash
./mvnw spring-boot:run
```

Or build and run the JAR:
```bash
./mvnw package -DskipTests
java -jar target/live-tracker-1.0.0.jar
```

The service starts on `http://localhost:8080`.

### 3. Test the API

**Mark event as live:**
```bash
curl -X POST http://localhost:8080/events/status \
  -H "Content-Type: application/json" \
  -d '{"eventId":"1234","status":"live"}'
```

**Watch Kafka topic (messages arrive every ~10 seconds):**
```bash
docker exec sporty-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic score-updates \
  --from-beginning
```

**Stop tracking:**
```bash
curl -X POST http://localhost:8080/events/status \
  -H "Content-Type: application/json" \
  -d '{"eventId":"1234","status":"not live"}'
```

**Health check:**
```bash
curl http://localhost:8080/actuator/health
```

## Running Tests

**Unit tests only (no Docker needed):**
```bash
./mvnw test
```

**Full suite including integration tests (no Docker needed):**
```bash
./mvnw verify
```

The integration test uses Spring's **`@EmbeddedKafka`** (in-JVM broker from `spring-kafka-test`) and **WireMock** (in-process) — no Docker or manual infrastructure required for tests.

---

## Design Decisions

### Scheduler: `ScheduledExecutorService` over `@Scheduled`

Spring's `@Scheduled` runs a single fixed-rate global task. This service needs **per-event lifecycle control** — each event independently starts and stops its own 10-second polling cycle. `ScheduledExecutorService.scheduleWithFixedDelay()` returns a `ScheduledFuture` that can be individually cancelled, making it the correct primitive here. `scheduleWithFixedDelay` (rather than `scheduleAtFixedRate`) is used so that the 10-second gap is measured from the end of one execution to the start of the next — if a poll takes longer than the interval, executions never overlap or pile up.

`ConcurrentHashMap.computeIfAbsent()` guarantees that LIVE received twice for the same event schedules exactly one task (atomic check-then-act).

### In-memory State

Event state is held in a `ConcurrentHashMap`. This is appropriate for a prototype — it's simple, fast, and thread-safe. In production, persistent state (Redis, database) would be required to survive restarts and support horizontal scaling.

### Retry Strategy

`@Retryable` on `ScoreEventPublisher.publish()` retries up to 3 attempts on `KafkaException`, with exponential backoff between attempts (500ms, then 1s; multiplier=2). The `@Recover` method logs and drops the message after exhaustion. The Kafka producer itself is configured with `acks=all`, `enable.idempotence=true`, and `retries=3` (see `application.yml`) for in-flight broker/transport hiccups; the `@Retryable` layer handles longer-lived failures that surface past the producer's own retry budget (bounded by `delivery.timeout.ms=8000`).

### Error Isolation in Polling Tasks

`ScorePollingTask.run()` wraps all logic in a `try/catch(Exception)`. This is mandatory: `ScheduledExecutorService` **silently stops rescheduling** a task if its `run()` method throws an unchecked exception. Without this guard, a single API timeout would permanently stop polling for that event with no visible error.

### EventStatus Enum

`status` is modelled as an enum (`LIVE` / `NOT_LIVE`) with custom `@JsonCreator` that accepts the human-readable strings `"live"` and `"not live"` from the API contract. This is cleaner than a boolean and makes intent clear in logs.

### Kafka: KRaft mode (no Zookeeper)

Zookeeper support was deprecated in Kafka 3.x and removed in Kafka 4.0. KRaft (Kafka Raft) is the current standard: simpler `docker-compose.yml` (one service instead of two), better performance ceiling, and forward-compatible.

### WireMock for External API

The external score API is mocked via WireMock. In `docker-compose.yml` it runs as a sidecar; in tests it runs in-process. This lets the service be fully runnable with zero real external dependencies.
