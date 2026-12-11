# RoomFlow

RoomFlow is a university campus room-booking and live occupancy-analytics microservice application. It pairs room reservations with simulated 5-second occupancy sensors to check people in automatically, flag no-shows, and compare booked hours against actual room use on a live dashboard.

This is my personal repository for the team project (`slienau/lap-roomflow-hackflow`). Alongside the full system architecture and setup, it documents the services and extensions I built and owned: `analytics-service`, the live SSE dashboard updates extension, `notification-service` with MailHog, the dashboard Recent Bookings widget, Live Occupancy fixes, and gateway SSE integration tests.

## Quick start

You need Docker (Docker Desktop, OrbStack, or Docker Engine with Compose). No `.env` file is required because every setting has a default; copy `.env.example` to `.env` if you want to override anything.

```bash
docker compose up --build -d --wait   # returns once every container is healthy
docker compose ps -a                  # kafka-init exited 0, everything else healthy
```

On Windows, run the helper scripts in Git Bash because they use `bash`, `curl`, and `jq`.

To build and test all six Java services (requires Java 21 and Docker for Testcontainers):

```bash
./mvnw verify
```

| URL | Purpose |
|---|---|
| http://localhost:8080 | Dashboard |
| http://localhost:8000/api | API gateway |
| http://localhost:8000/swagger-ui.html | Swagger UI for catalog, booking, and analytics (authorize writes with a `demo-admin` token; see [keycloak.md](docs/services/keycloak.md#keycloak-setup)) |
| http://localhost:8090 | Kafka UI (topics, consumer groups, dead-letter topics) |
| http://localhost:8025 | MailHog (emails sent by `notification-service`) |
| http://localhost:8180 | Keycloak admin console, user `admin` (demo user tokens are in [keycloak.md](docs/services/keycloak.md#keycloak-setup)) |

## System architecture

The stack runs six Spring Boot 4.2 services, a TypeScript dashboard behind Nginx, Apache Kafka 4.4 in KRaft mode, four PostgreSQL 18 databases, MailHog, and Keycloak. Everything starts from one `docker compose up`. See [docs/architecture.md](docs/architecture.md) for the full container layout and configuration details.

The services follow five rules:

1. One owner per entity and one database per service. No service reads another service's database.
2. Services communicate internally only through Kafka. The API gateway (`:8000`) is the only synchronous HTTP entry point.
3. State needed by another service travels as an event. `booking-service` maintains its own replica of `catalog.rooms`, and `analytics-service` builds its entire read model from events.
4. Kafka consumers are idempotent (`processed_event`), ordered per room (`key = roomId`), durable (`auto.offset.reset=earliest`), and dead-letter after 3 attempts (or immediately on invalid JSON).
5. `catalog-service` and `booking-service` publish via a transactional outbox ([ADR 0004](docs/adr/0004-transactional-outbox.md)), so database state and outbox rows commit together. `sensor-simulator` has no database and publishes readings directly.

### System and ownership overview

Green boxes mark the services, databases, and tools I built and owned; teal-accented boxes mark shared components where I built specific features or test suites.

```mermaid
flowchart TB
    classDef owned fill:#dcfce7,stroke:#16a34a,color:#14532d,stroke-width:2px
    classDef shared fill:#ecfeff,stroke:#0891b2,color:#164e63,stroke-width:2px
    classDef peer fill:#f1f5f9,stroke:#64748b,color:#0f172a,stroke-width:1.5px
    classDef kafkaStyle fill:#0f172a,stroke:#334155,color:#f8fafc,stroke-width:2px
    classDef authStyle fill:#fef3c7,stroke:#d97706,color:#78350f,stroke-width:1.5px

    user(["Browser / demo.sh<br/>HTTP + Bearer JWT"]):::peer
    dash["dashboard :8080<br/>Nginx + TS SPA<br/>(Owned: Recent Bookings #37, Live Occupancy fixes)"]:::shared
    gw["gateway :8000 (/api/*)<br/>Spring Cloud Gateway<br/>(Owned: SSE pass-through & 503 tests)"]:::shared
    kc["keycloak :8180<br/>JWT roles: admin / user"]:::authStyle

    cat["catalog-service<br/>Spring Boot 4 + JPA<br/>Buildings & Rooms"]:::peer
    book["booking-service<br/>Spring Boot 4 + JPA<br/>Rules + Outbox"]:::peer
    ana["analytics-service (Owned)<br/>Boot 4 + JdbcClient + SSE<br/>5 GETs + /analytics/stream"]:::owned
    notif["notification-service (Owned)<br/>Boot 4 + JdbcClient + Mail<br/>SMTP -> MailHog :8025"]:::owned
    sim["sensor-simulator<br/>Boot 4 (in-memory)<br/>1 reading / 5 s"]:::peer

    kafka[("Apache Kafka 4.4 KRaft<br/>Plain JSON strings · key = roomId · 3 partitions<br/>catalog.rooms · bookings.events · sensors.occupancy · topic.DLT")]:::kafkaStyle

    catdb[("catalog-db<br/>PostgreSQL 18")]:::peer
    bookdb[("booking-db<br/>PostgreSQL 18")]:::peer
    anadb[("analytics-db (Owned)<br/>PG 18 + Flyway (5 tables)")]:::owned
    notifdb[("notification-db (Owned)<br/>PG 18 + Flyway (2 tables)")]:::owned
    mail[("MailHog (Owned)<br/>SMTP :1025 / UI :8025")]:::owned

    user --> dash -->|"/api/*"| gw
    user --> gw
    gw -.->|"JWKS verify"| kc
    gw --> cat & book
    gw -->|"REST + SSE"| ana

    cat --- catdb
    book --- bookdb
    ana --- anadb
    notif --- notifdb

    cat -->|"pub"| kafka
    book <-->|"pub / sub"| kafka
    kafka -->|"all 3 topics"| ana
    kafka -->|"rooms + bookings"| notif
    sim <-->|"rooms + bookings / readings"| kafka
    notif -->|"SMTP :1025"| mail
```

| Service | Owns | Database | Publishes | Consumes |
|---|---|---|---|---|
| `catalog-service` | Buildings, rooms | `catalog-db` | `catalog.rooms` | — |
| `booking-service` | Bookings, check-in, no-show logic | `booking-db` | `bookings.events` | `catalog.rooms`, `sensors.occupancy` |
| `analytics-service` | KPIs, live occupancy, chart read model, SSE stream | `analytics-db` | — (DLT on failure) | `catalog.rooms`, `bookings.events`, `sensors.occupancy` |
| `sensor-simulator` | In-memory room/booking schedule | none | `sensors.occupancy` | `catalog.rooms`, `bookings.events` |
| `notification-service` | Room-name replica, email delivery log | `notification-db` | — (DLT on failure) | `catalog.rooms`, `bookings.events` |
| `gateway` | Routing, JWT validation, `503` Problem Details | none | — | — |
| `dashboard` | TypeScript UI, widget polling, `EventSource` client | none | — | — |

## My contributions

My scope covered the read side, event-driven notifications, live browser updates, and the dashboard and gateway glue connecting them:

- Built `analytics-service` with a PostgreSQL read model (`V2__read_model.sql`, five tables, no cross-topic foreign keys), idempotent `@Transactional` Kafka consumers for all three topics, dead-letter handling (`KafkaErrorHandlingConfig`), and five read-only REST endpoints powered by plain-SQL `JdbcClient` queries.
- Led the live dashboard updates extension (`GET /analytics/stream`) using Spring `SseEmitter`. After a read-model transaction commits, `@TransactionalEventListener(AFTER_COMMIT)` records dirty change kinds (`rooms-changed`, `bookings-changed`, `occupancy-changed`), a scheduled task flushes coalesced data-free signals once per second, heartbeats go out every 15 seconds, and `shutdown()` closes emitters cleanly so container stops do not hang.
- Scaffolded `notification-service` with `notification-db` Flyway migrations, Docker Compose wiring for `mailhog/mailhog:v1.0.1`, a local room-name replica consumer, and `BookingNotificationService` to send `Booking confirmed`, `No-show warning`, and `Room deleted` emails over SMTP to MailHog using the same deduplication and DLT handling.
- Implemented the Dashboard Recent Bookings widget with status badges, filters, and a room-catalog load guard (`recent-bookings.ts`), fixed Live Occupancy animation, focus, and held-booking edge cases (`occupancy.ts`), and wrote gateway integration tests (`AnalyticsStreamPassThroughTest`, `UnavailableServiceTest`) checking unbuffered SSE pass-through and `503` Problem Details when `analytics-service` is down.

### Analytics REST endpoints

All five endpoints are read-only `GET` routes under `/analytics/*` (exposed via the gateway at `/api/analytics/*`) and accept an optional `?buildingId=` UUID filter.

| Endpoint | Dashboard visual | Calculation and key rule |
|---|---|---|
| `GET /analytics/kpis` | 4 KPI number tiles | `activeRooms`, `bookingsToday` (non-cancelled in `CAMPUS_TIMEZONE`), `roomsOccupiedNow` (latest reading fresher than 15 s = `3 * SIMULATOR_INTERVAL`), `noShowRate7d` (`NO_SHOW / (CHECKED_IN + NO_SHOW)`) |
| `GET /analytics/occupancy` | Live occupancy bars | Current `peopleCount / capacity` per active room from `room_current_occupancy` |
| `GET /analytics/bookings-per-day` | 14-day line chart | Bookings created per day (`days=14`, zero-filled in `Europe/Berlin`), including cancelled bookings and deleted rooms |
| `GET /analytics/booked-vs-used` | 7-day grouped bars | Per active room: overlap-clamped `bookedHours` vs. `usedHours` summed from 5-second `occupancy_reading` rows |
| `GET /analytics/top-rooms` | Top 5 rooms table | Ranked by started non-cancelled booking count (tie-break on booked hours) with query-time utilisation % (occupied time inside non-cancelled bookings divided by booked time, capped at 100%) |

## How the workflows work

### Inside analytics-service

Kafka listener threads write to PostgreSQL and flag dirty `ChangeKind` values after commit; they never push directly to browser connections. Scheduled threads coalesce signals and send heartbeats over `SseEmitter`, while REST controllers serve plain-SQL read queries.

```mermaid
flowchart LR
    classDef listener fill:#dbeafe,stroke:#2563eb,color:#1e3a8a,stroke-width:1.5px
    classDef errStyle fill:#fee2e2,stroke:#dc2626,color:#7f1d1d,stroke-width:1.5px
    classDef writeStyle fill:#dcfce7,stroke:#16a34a,color:#14532d,stroke-width:1.5px
    classDef dbStyle fill:#064e3b,stroke:#10b981,color:#ecfdf5,stroke-width:2px
    classDef sseStyle fill:#fef3c7,stroke:#d97706,color:#78350f,stroke-width:1.5px
    classDef readStyle fill:#e0e7ff,stroke:#4f46e5,color:#312e81,stroke-width:1.5px

    subgraph S1["1. Kafka listeners"]
        direction TB
        L1["RoomEventListener<br/>catalog.rooms + Jackson 3"]:::listener
        L2["BookingEventListener<br/>bookings.events + Jackson 3"]:::listener
        L3["SensorReadingListener<br/>sensors.occupancy + Jackson 3"]:::listener
        ERR["KafkaErrorHandlingConfig<br/>JacksonException: 0 retries<br/>Other errors: 3 tries (2 s, 10 s) -> topic.DLT"]:::errStyle
    end

    subgraph S2["2. Transactional write side"]
        direction TB
        RMS["ReadModelServices (3)<br/>Single @Transactional boundary"]:::writeStyle
        PED["ProcessedEventRepository<br/>Propagation.MANDATORY<br/>INSERT ... ON CONFLICT DO NOTHING"]:::writeStyle
        REPO["JdbcClient repositories<br/>Booking: updated_at <= EXCLUDED<br/>Occupancy: current + reading row"]:::writeStyle
        DB[("analytics-db (PostgreSQL 18)<br/>processed_event · room · booking<br/>room_current_occupancy · occupancy_reading<br/>No cross-topic foreign keys")]:::dbStyle
    end

    subgraph S3["3. Live updates SSE"]
        direction TB
        SSE_SVC["ChangeSignalStreamService<br/>@TransactionalEventListener (AFTER_COMMIT)<br/>@Scheduled 1 s coalesce flush<br/>@Scheduled 15 s :heartbeat · shutdown()"]:::sseStyle
        SSE_CTRL["ChangeSignalController<br/>GET /analytics/stream<br/>SseEmitter(0L) · data-free signals"]:::sseStyle
    end

    subgraph S4["4. REST read side"]
        direction TB
        QREPO["Query repositories (JdbcClient)<br/>KpiQueryRepository · OccupancyRepository<br/>ChartsQueryRepository (AT TIME ZONE + EXISTS)"]:::readStyle
        CTRL["5 GET controllers<br/>Kpi · LiveOccupancy · Charts<br/>OpenAPI + ?buildingId="]:::readStyle
        EXC["ApiExceptionHandler<br/>400 RFC 9457 ProblemDetail"]:::errStyle
    end

    L1 & L2 & L3 --> RMS
    L1 & L2 & L3 -.->|"on error"| ERR
    RMS --> PED --> REPO --> DB
    RMS -.->|"ReadModelChangedEvent (AFTER_COMMIT)"| SSE_SVC --> SSE_CTRL
    DB --> QREPO --> CTRL
    CTRL -.->|"validation error"| EXC
```

### End-to-end booking sequence

When a client submits `POST /api/bookings`, `booking-service` writes the booking and outbox row in one transaction. Once Kafka receives `BOOKING_CREATED`, `analytics-service` and `notification-service` process the event independently in their own consumer groups.

```mermaid
sequenceDiagram
    autonumber
    participant Client as Client / Dashboard
    participant Gateway as Gateway + JWT
    participant Booking as booking-service
    participant Kafka as Kafka (bookings.events)
    participant Analytics as analytics-service
    participant Notif as notification-service / MailHog

    rect rgba(241, 245, 249, 0.7)
        Client->>Gateway: POST /api/bookings (Bearer JWT)
        Gateway->>Booking: Verify role (user/admin) and forward
        Booking->>Booking: Check overlap & capacity, TX commit (booking + outbox)
        Booking->>Kafka: Publish BOOKING_CREATED (key = roomId)
    end

    par Independent consumer groups
        rect rgba(220, 252, 231, 0.6)
            Kafka->>Analytics: Deliver BOOKING_CREATED
            Analytics->>Analytics: TX markProcessed + upsert booking
            Analytics->>Analytics: AFTER_COMMIT adds BOOKINGS to pendingKinds
            Note over Analytics: Coalesce up to 1 s
            Analytics-->>Gateway: SSE event bookings-changed (unbuffered)
            Gateway-->>Client: SSE event bookings-changed
            Client->>Gateway: Reload GET /api/analytics/kpis & /api/bookings
        end
    and
        rect rgba(254, 243, 199, 0.6)
            Kafka->>Notif: Deliver BOOKING_CREATED
            Notif->>Notif: TX markProcessed + lookup room name in replica
            Notif->>Notif: Send SMTP Booking confirmed email to MailHog :1025
        end
    end
```

### Error handling, deduplication, and downtime catch-up

Every Kafka record follows the same path in both `analytics-service` and `notification-service`. Duplicate `eventId` values are ignored inside the database transaction and never go to a dead-letter topic. Unparseable JSON skips retries and goes straight to `<topic>.DLT`; transient database or SMTP errors retry three times with backoff before dead-lettering.

```mermaid
flowchart LR
    classDef startStyle fill:#0f172a,stroke:#334155,color:#f8fafc,stroke-width:2px
    classDef parseStyle fill:#dbeafe,stroke:#2563eb,color:#1e3a8a,stroke-width:1.5px
    classDef txStyle fill:#dcfce7,stroke:#16a34a,color:#14532d,stroke-width:1.5px
    classDef dupStyle fill:#d1fae5,stroke:#059669,color:#065f46,stroke-width:1.5px
    classDef doneStyle fill:#065f46,stroke:#10b981,color:#ecfdf5,stroke-width:2px
    classDef retryStyle fill:#fef3c7,stroke:#d97706,color:#78350f,stroke-width:1.5px
    classDef dltStyle fill:#fee2e2,stroke:#dc2626,color:#7f1d1d,stroke-width:2px

    A["Kafka record arrives<br/>fixed group-id<br/>auto.offset.reset=earliest"]:::startStyle
    B["Jackson 3 parse<br/>+ event.validate()"]:::parseStyle
    C["@Transactional dedup<br/>INSERT processed_event<br/>ON CONFLICT DO NOTHING"]:::txStyle
    D["Duplicate (inserted == 0)<br/>Log, skip, commit offset<br/>Never sent to .DLT"]:::dupStyle
    E["Apply and commit TX<br/>Upsert DB or send mail<br/>Commit Kafka offset"]:::txStyle
    F["Done: advance offset<br/>(Restart resumes here)"]:::doneStyle
    G["Transient failure (DB / SMTP)<br/>TX rolls back -> 3 attempts<br/>Backoff: 2 s (1x), then 10 s (5x)"]:::retryStyle
    H["topic.DLT (same partition)<br/>Unchanged JSON published + logged<br/>(eventId, topic, partition, offset)"]:::dltStyle

    A --> B
    B -->|"valid"| C
    B -->|"JacksonException (0 retries)"| H
    C -->|"new eventId"| E --> F
    C -->|"duplicate eventId"| D
    C -.->|"validate / DB / SMTP error"| G
    E -.->|"DB / SMTP error"| G
    G -->|"after 3rd failure"| H
```

During planned or unexpected downtime (verified in Demo Step 5):

- `ChangeSignalStreamService.shutdown()` marks the service as closing and completes open `SseEmitter` instances under per-emitter locks so the container exits immediately.
- The gateway stays up: catalog and booking endpoints keep working while `/api/analytics/*` returns `503 Service Unavailable` with RFC 9457 Problem Details.
- The dashboard displays an unavailable banner and drops back to 5-second polling.
- When `analytics-service` restarts, Kafka delivers all queued events from the last committed offset, `analytics-db` catches up, and `EventSource` reconnects automatically without a page reload.

## Key design decisions

| Decision | Why it was chosen | Alternative rejected | Trade-off accepted |
|---|---|---|---|
| CQRS read model (`analytics-db`) | Enforces database-per-service, isolates heavy analytical queries, and survives downtime | Shared database or synchronous HTTP calls to catalog and booking | Eventual consistency (~0.5–1 s behind writes) |
| `JdbcClient` plain SQL in analytics | CTEs, `AT TIME ZONE` bucketing, window overlaps, and `ON CONFLICT` upserts stay clear and fast in SQL | Spring Data JPA / Hibernate or jOOQ | SQL correctness verified by Testcontainers rather than the Java compiler |
| No cross-topic FKs + query-time utilisation | Kafka does not order across topics; sensor readings can arrive before `BOOKING_CREATED`, so SQL `EXISTS` joins them at query time | Foreign keys or pre-computed counters | Slightly heavier read SQL, kept under 200 ms with composite indexes |
| Data-free SSE change signals ([ADR 0010](docs/adr/0010-live-updates-as-change-signals.md)) | One-way HTTP `GET` passes the gateway and Nginx without protocol upgrades, auto-reconnects, and respects per-client `?buildingId=` filters | WebSockets, pushing full JSON payloads, or polling only | One extra REST fetch per signal and a 15 s `:heartbeat` for proxies |
| Transactional `processed_event` + SMTP | Same DB transaction makes analytics effectively once despite Kafka at-least-once delivery | Kafka Transactions (only cover Kafka-to-Kafka, not Postgres or SMTP) | In `notification-service`, a crash between SMTP send and DB commit can send one duplicate email |
| Plain JSON strings ([ADR 0009](docs/adr/0009-events-as-json-strings.md)) | Zero Java class coupling across services; matches outbox raw JSON payloads | Spring `JsonSerializer` (`__TypeId__` headers) or Avro + Schema Registry | Must configure `JacksonException` as non-retryable so bad JSON goes straight to `.DLT` |
| Apache Kafka KRaft ([ADR 0001](docs/adr/0001-kafka-kraft-as-broker.md)) | Native per-room ordering (`key = roomId`), consumer-group offset tracking, and log replay without ZooKeeper | RabbitMQ or ActiveMQ | Heavier broker startup and Docker memory footprint |
| Transactional outbox and gateway JWT auth ([ADR 0004](docs/adr/0004-transactional-outbox.md), [ADR 0007](docs/adr/0007-auth-at-the-gateway.md)) | Outbox prevents lost events on crash; gateway JWT centralizes role checks while keeping `GET`s and `EventSource` simple | Direct `kafkaTemplate.send()` or per-service auth | ~500 ms outbox poll interval; backend services do not see caller identity |

## Topics and events

Every topic is keyed by `roomId` (keeping events for a room in order) and has 3 partitions. `kafka-init` creates all topics and `<topic>.DLT` dead-letter topics before services start. Full schemas are in [docs/events.md](docs/events.md), with sample payloads in [contracts/events/](contracts/events/).

| Topic | Producer | Consumers | Event types |
|---|---|---|---|
| `catalog.rooms` | `catalog-service` | `booking-service`, `analytics-service`, `sensor-simulator`, `notification-service` | `ROOM_CREATED`, `ROOM_UPDATED`, `ROOM_DELETED` |
| `bookings.events` | `booking-service` | `analytics-service`, `sensor-simulator`, `notification-service` | `BOOKING_CREATED`, `BOOKING_UPDATED`, `BOOKING_CANCELLED`, `BOOKING_CHECKED_IN`, `BOOKING_NO_SHOW` |
| `sensors.occupancy` | `sensor-simulator` | `booking-service`, `analytics-service` | `SENSOR_READING` |
| `<topic>.DLT` | Spring Kafka recoverer | — (inspected in Kafka UI) | Failed records, unchanged |

Every event is a JSON string carrying `eventId` (UUID), `eventType`, and `timestamp` (UTC), plus the room snapshot, booking snapshot, or reading fields (`roomId`, `peopleCount`). Consumers use fixed group IDs equal to the service name and `auto.offset.reset=earliest`, committing offsets after the database transaction succeeds.

## Tech stack and key files

| Layer | Technology | Usage |
|---|---|---|
| Runtime and web | Java 21, Spring Boot 4.2.0, Maven | `spring-boot-starter-webmvc`, springdoc-openapi 3.2.1, Actuator healthchecks |
| Database | PostgreSQL 18.7, `JdbcClient`, Flyway 12 | `analytics-db` (5 tables) and `notification-db` (2 tables) with versioned SQL migrations |
| Messaging | Apache Kafka 4.4 (KRaft), Spring Kafka 4.2 | `StringDeserializer` + Jackson 3 `JsonMapper`, `DefaultErrorHandler` + `DeadLetterPublishingRecoverer` |
| Live updates and mail | Spring `SseEmitter`, Spring Mail, MailHog | `GET /analytics/stream` (1 s coalesce + 15 s `:heartbeat`), SMTP `:1025` to MailHog `:8025` |
| Testing | Testcontainers 2.0.5, ArchUnit, Awaitility | Real Postgres, Kafka, and MailHog containers in `./mvnw verify`, plus package-boundary and contract tests |

### Key files I implemented

| File | Responsibility |
|---|---|
| [KafkaErrorHandlingConfig.java](analytics/src/main/java/it/lap/roomflow/analytics/kafka/KafkaErrorHandlingConfig.java) | 3 attempts (2 s, 10 s backoff) to `<topic>.DLT`; 0 retries for `JacksonException` |
| [ProcessedEventRepository.java](analytics/src/main/java/it/lap/roomflow/analytics/kafka/ProcessedEventRepository.java) | `Propagation.MANDATORY` + `INSERT ... ON CONFLICT DO NOTHING` inside the consumer transaction |
| [BookingRepository.java](analytics/src/main/java/it/lap/roomflow/analytics/booking/BookingRepository.java) | Booking upsert with `WHERE booking.updated_at <= EXCLUDED.updated_at` stale-snapshot guard |
| [OccupancyReadModelService.java](analytics/src/main/java/it/lap/roomflow/analytics/occupancy/OccupancyReadModelService.java) | Updates `room_current_occupancy` and appends 5 s `occupancy_reading` rows when `peopleCount >= 1` |
| [ChartsQueryRepository.java](analytics/src/main/java/it/lap/roomflow/analytics/charts/ChartsQueryRepository.java) | Plain-SQL CTEs for `AT TIME ZONE`, window-clamped booked hours, and query-time `EXISTS` utilisation |
| [ChangeSignalStreamService.java](analytics/src/main/java/it/lap/roomflow/analytics/stream/ChangeSignalStreamService.java) | `AFTER_COMMIT` listener, 1 s coalesced SSE flush, 15 s `:heartbeat`, graceful `shutdown()` |
| [ApiExceptionHandler.java](analytics/src/main/java/it/lap/roomflow/analytics/web/ApiExceptionHandler.java) | `@RestControllerAdvice` returning RFC 9457 `ProblemDetail` (`400`) with `errors[]` |
| [BookingNotificationService.java](notification/src/main/java/it/lap/roomflow/notification/booking/BookingNotificationService.java) | Idempotent TX: `markProcessed`, local room-name lookup, SMTP email to MailHog |
| [recent-bookings.ts](dashboard/src/widgets/recent-bookings.ts) | Dashboard Recent Bookings widget with status badges, filters, and room-catalog load guard |
| [AnalyticsStreamPassThroughTest.java](gateway/src/test/java/it/lap/roomflow/gateway/AnalyticsStreamPassThroughTest.java) | Verifies unbuffered SSE pass-through and unset read timeout at the gateway |

## Running the demo and verification

[`demo/demo.sh`](demo/demo.sh) walks through the six verification scenarios end to end. Set a 1-minute check-in window so step 4 finishes in a minute instead of the 15-minute production default:

```bash
export CHECKIN_WINDOW=PT1M
docker compose up --build -d --wait
demo/warmup.sh          # optional: runs ~6 min of real bookings so charts start populated
demo/demo.sh --no-pause # or omit --no-pause to step interactively
```

With `AUTH_ENABLED=true` (the default), the demo script fetches a `demo-admin` token from Keycloak for write requests. To run without Keycloak, restart only the gateway with auth disabled: `AUTH_ENABLED=false docker compose up -d --wait --no-deps gateway`.

| Step | Scenario verified |
|---|---|
| 1 | Checks gateway health, service readiness, `CHECKIN_WINDOW`, and Keycloak token retrieval |
| 2 | Creates a building, room, and booking (retrying transient `400 UNKNOWN_ROOM` during Kafka sync), triggering confirmation email in MailHog |
| 3 | Exercises `409 BOOKING_OVERLAP`, `409 CAPACITY_EXCEEDED`, and `400` validation errors (`errors[]`) |
| 4 | Runs `[attend]` and `[no-show]` bookings; verifies `CHECKED_IN` vs. `NO_SHOW`, live occupancy, no-show KPI, and MailHog warning email |
| 5 | Stops `analytics-service`, creates three bookings while it is down, restarts it, and verifies exact catch-up counts |
| 6 | Deletes the room: future bookings transition to `CANCELLED` while checked-in bookings keep their status |

For full automated verification:

- `./mvnw verify` runs unit tests and Testcontainers integration tests across all six services.
- `CHECKIN_WINDOW=PT1M scripts/restart-test.sh --strict --fresh-images` rebuilds images from scratch, restarts each container under load, and checks that consumer lag returns to 0 with no dead letters ([docs/services/infrastructure.md](docs/services/infrastructure.md#restart-tests)).

## Documentation

| Document | Contents |
|---|---|
| [docs/architecture.md](docs/architecture.md) | Containers, system invariants, key flows, booking lifecycle, configuration |
| [docs/events.md](docs/events.md) | Topics, event envelope and payloads, consumer and producer rules |
| [docs/api.md](docs/api.md) | REST conventions, status codes, RFC 9457 error format, OpenAPI |
| [docs/services/](docs/services/) | Service work packages (`analytics.md`, `notification.md`, `live-updates.md`, `dashboard.md`, `gateway.md`, `keycloak.md`, etc.) |
| [docs/adr/](docs/adr/) | Architecture decision records (`0001`–`0010`) |
| [openapi/](openapi/) | Exported OpenAPI specs (served live at `/api/docs/<service>`) |
| [contracts/events/](contracts/events/) | Example JSON payload for every event type |
| [GLOSSARY.md](GLOSSARY.md) | Domain definitions |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Prerequisites, local workflow, and PR conventions |
