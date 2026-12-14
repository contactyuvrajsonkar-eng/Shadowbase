# ShadowBase Backend (`testcontainers-postgres-manager`)

Spring Boot REST + Server-Sent Events (SSE) service that provisions, seeds, migrates, monitors, and tears down ephemeral Dockerized PostgreSQL sandboxes using Testcontainers. It supports both a built-in SQL **simulator** (`sandbox.replay.mode=simulator`) and real Debezium/Kafka **CDC replay** (`sandbox.replay.mode=cdc`) powered by the `replay-mapper` and `cdc-consumer` modules.

All endpoints and JSON payloads align with [`docs/api-contract.md`](../docs/api-contract.md).

---

## Tech Stack

- **Java**: 21
- **Spring Boot**: 4.1.2 (`spring-boot-starter-webmvc`, `spring-boot-starter-jdbc`, `spring-boot-starter-validation`)
- **Database & Containers**: PostgreSQL JDBC driver, Testcontainers (`testcontainers-postgresql`, `postgres:17-alpine`)
- **SQL Impact Analysis**: JSqlParser 5.4 (`com.github.jsqlparser:jsqlparser`)
- **CDC & Mapping Modules**: `com.shadowbase:cdc-consumer:1.0-SNAPSHOT`, `com.shadowbase:replay-mapper:1.0-SNAPSHOT`
- **Build Tool**: Maven Wrapper (`./mvnw` / `mvnw.cmd`)

---

## Architecture & Packages

```text
Frontend / Postman / curl  (http://localhost:8080/api/v1)
        │
        ▼
SandboxController          (REST + SSE endpoints, Jakarta @Valid validation)
        │
        ├──► GlobalExceptionHandler   (Maps ApiException, validation, enum & web errors to ApiErrorResponse)
        │
        ▼
SandboxService             (Capacity reservation, per-sandbox lifecycle & locking)
        ├──► SandboxRegistry          (In-memory sandbox & ID counters: sbx-001, mig-001, ...)
        ├──► SandboxSeeder            (Creates public.customers & public.orders + sample rows)
        ├──► MigrationImpactAnalyzer  (JSqlParser AST check for heavily queried dropped columns)
        ├──► SandboxMigrator          (Transactional DDL/SQL execution with 30s query timeout)
        ├──► ReplayEngine
        │      ├── SandboxReplayer    (simulator mode: scheduled 3-query loop per sandbox)
        │      └── SandboxCdcReplayer (cdc mode: KafkaReplayLoop + StreamReplayer + group cleanup)
        ├──► SandboxTelemetry         (Metrics, column usage, bounded errors & parser warnings, stats)
        └──► SandboxEventStreamer     (SSE broadcaster: metrics, sql-error, parser-warning)
```

Packages under `src/main/java/com/internship/testcontainers_postgres_manager`:

- **Configuration**: `DockerStartupCheck` — tracks and logs whether Docker is reachable by Testcontainers on `ApplicationReadyEvent`.
- **Health**: `HealthController` — exposes `GET /api/v1/health` (`status`, `dockerAvailable`, `replayMode`, `activeSandboxes`, `maxSandboxes`).
- **Controller**: `SandboxController` — exposes `/api/v1/sandboxes/**`.
- `dto`: Request/response records and enums (`CreateSandboxRequest`, `SandboxResponse`, `SandboxStatus`, `SeedRequest`, `SeedResponse`, `MigrationRequest`, `MigrationResponse`, `MigrationWarning`, `ReplayRequest`, `ReplayAction`, `ReplayResponse`, `ReplayStatus`, `MetricsResponse`, `MetricsEvent`, `SqlErrorsResponse`, `SqlErrorItem`, `ParserWarningsResponse`, `ParserWarningItem`, `ReplayStatsResponse`, `ApiErrorResponse`).
- `exception`: `ApiException` and `GlobalExceptionHandler`.
- `service`: `SandboxService`, `SandboxRegistry`, `SandboxRecord`, `SandboxSeeder`, `SandboxMigrator`, `MigrationImpactAnalyzer`, `ReplayEngine`, `SandboxReplayer`, `SandboxCdcReplayer`, `SandboxTelemetry`, `TelemetryReplayListener`, and `SandboxEventStreamer`.

---

## Prerequisites & Running Locally

### Prerequisites
- **JDK 21**
- **Docker Desktop** running (`Engine running`)
- **Kafka + Debezium Connect** (only required when running with `sandbox.replay.mode=cdc`; see root [`README.md`](../README.md) and [`docker-compose.yml`](../docker-compose.yml))

### Run from Repository Root

Start in default **simulator** mode (no Kafka required):

```powershell
.\mvnw.cmd -pl backend -am spring-boot:run
```

Or build the executable JAR and run in **CDC** mode:

```powershell
.\mvnw.cmd -pl backend -am -DskipTests package
java -jar backend\target\testcontainers-postgres-manager-0.0.1-SNAPSHOT.jar --sandbox.replay.mode=cdc
```

The API listens on `http://localhost:8080/api/v1` by default (override with `--server.port=18081` if needed).

For full Docker Compose infrastructure, `backend/Dockerfile` container build/run steps, Windows `hosts` configuration (`127.0.0.1 kafka`), and troubleshooting, see [`docs/docker-setup.md`](../docs/docker-setup.md).

### Frontend Local Integration

If running the Vite frontend locally (`http://localhost:5173`), copy [`../frontend.env`](../frontend.env) to `frontend/.env` (`VITE_SANDBOX_ID=sbx-001`). Vite proxies `/api` requests to `http://localhost:8080`.

---

## Configuration (`application.properties`)

| Property | Default | Description |
|---|---|---|
| `spring.autoconfigure.exclude` | `DataSourceAutoConfiguration` | Prevents Spring Boot from connecting to a database at startup; each sandbox manages its own dynamic JDBC URL. |
| `sandbox.postgres.image` | `postgres:17-alpine` | Docker image used for ephemeral sandbox containers. |
| `sandbox.postgres.database` | `sandbox_db` | Database name created inside each sandbox container. |
| `sandbox.postgres.username` | `sandbox_user` | PostgreSQL user created inside each container (a fresh random UUID password is generated per container). |
| `sandbox.max-sandboxes` | `3` | Maximum concurrent sandboxes allowed (`409 SANDBOX_LIMIT_REACHED` when exceeded). |
| `sandbox.replay.mode` | `simulator` | Replay engine selector: `simulator` or `cdc` (`debezium` alias also accepted). |
| `sandbox.replay.interval-ms` | `1000` | Pause between rounds in simulator mode (ms). |
| `sandbox.events.interval-ms` | `1000` | Interval between SSE `metrics` pushes (ms). |
| `sandbox.replay.kafka.bootstrap-servers` | `localhost:9092` | Kafka bootstrap servers used when `sandbox.replay.mode=cdc`. |
| `sandbox.replay.fk-max-attempts` | `10` | Total attempts (initial + retries) for `23503` FK violations before skipping and recording an error. |
| `sandbox.replay.fk-retry-delay-ms` | `1000` | Minimum clock delay between retries of a parked FK event (ms). |

---

## REST & SSE API Reference

Base URL: `http://localhost:8080/api/v1`  
All timestamps are UTC ISO-8601 truncated to seconds (`2026-11-13T17:20:00Z`).

| Method & Path | Description | Success Status |
|---|---|---|
| `GET /health` | Returns backend status, `dockerAvailable` (`?refreshDocker=true`), `replayMode`, and sandbox capacity | `200 OK` |
| `POST /sandboxes` | Starts a new PostgreSQL container (`CREATED`) | `201 Created` |
| `GET /sandboxes/{sandboxId}` | Fetches current sandbox metadata and status | `200 OK` |
| `POST /sandboxes/{sandboxId}/seed` | Creates `public.customers` & `public.orders` and inserts sample rows (`SEEDED`) | `200 OK` |
| `POST /sandboxes/{sandboxId}/migrations` | Runs SQL script in a single transaction + JSqlParser impact warnings | `200 OK` |
| `POST /sandboxes/{sandboxId}/replay` | Starts (`START`) or stops (`STOP`) replay (`RUNNING` / `STOPPED`) | `200 OK` |
| `GET /sandboxes/{sandboxId}/metrics` | Returns `queriesReplayed`, `errorCount`, `errorRatePercent`, `lagMs`, `updatedAt` | `200 OK` |
| `GET /sandboxes/{sandboxId}/errors?limit=50` | Returns newest SQL errors (`limit`: `1..500`, max 500 stored) | `200 OK` |
| `GET /sandboxes/{sandboxId}/warnings?limit=50` | Returns newest CDC parser warnings (`limit`: `1..500`, max 500 stored) | `200 OK` |
| `GET /sandboxes/{sandboxId}/stats` | Returns aggregate replay statistics (`totalProcessed`, `appliedCount`, `failedCount`, `warnedCount`, `ignoredCount`, `waitingCount`, `startedAt`, `updatedAt`) | `200 OK` |
| `GET /sandboxes/{sandboxId}/events` | Opens SSE stream (`metrics`, `sql-error`, `parser-warning`) | `200 OK` (`text/event-stream`) |
| `DELETE /sandboxes/{sandboxId}` | Stops replay & container, closes SSE streams, and best-effort deletes CDC consumer group | `204 No Content` |

### Quick Demo Flow (PowerShell)

```powershell
# 1. Create sandbox (returns sbx-001)
Invoke-RestMethod -Method Post -Uri "http://localhost:8080/api/v1/sandboxes" `
  -ContentType "application/json" `
  -Body '{"name":"orders-risk-check","sourceDatabase":"shadowbase_prod"}'

# 2. Seed sample schema and rows
Invoke-RestMethod -Method Post -Uri "http://localhost:8080/api/v1/sandboxes/sbx-001/seed" `
  -ContentType "application/json" -Body '{"mode":"snapshot"}'

# 3. Start replay
Invoke-RestMethod -Method Post -Uri "http://localhost:8080/api/v1/sandboxes/sbx-001/replay" `
  -ContentType "application/json" -Body '{"action":"START"}'

# 4. Apply a migration
Invoke-RestMethod -Method Post -Uri "http://localhost:8080/api/v1/sandboxes/sbx-001/migrations" `
  -ContentType "application/json" `
  -Body '{"script":"ALTER TABLE public.orders DROP COLUMN status;"}'

# 5. Inspect metrics, errors, parser warnings, and replay stats
Invoke-RestMethod -Uri "http://localhost:8080/api/v1/sandboxes/sbx-001/metrics"
Invoke-RestMethod -Uri "http://localhost:8080/api/v1/sandboxes/sbx-001/errors?limit=50"
Invoke-RestMethod -Uri "http://localhost:8080/api/v1/sandboxes/sbx-001/warnings?limit=50"
Invoke-RestMethod -Uri "http://localhost:8080/api/v1/sandboxes/sbx-001/stats"
```

### Standard Error Format & Codes

All errors return `application/json` using `ApiErrorResponse`:

```json
{
  "timestamp": "2026-11-13T17:26:00Z",
  "status": 404,
  "code": "SANDBOX_NOT_FOUND",
  "message": "Sandbox not found",
  "path": "/api/v1/sandboxes/sbx-999"
}
```

| Code | HTTP Status | When Returned |
|---|---|---|
| `VALIDATION_ERROR` | `400` | Invalid/missing JSON body, invalid enum value (e.g. `action`), invalid query param type, or `limit` outside `1..500`. |
| `SANDBOX_NOT_FOUND` | `404` | Unknown `sandboxId`. |
| `SANDBOX_NOT_READY` | `409` | Sandbox is `CREATED` (not seeded before replay), `SEEDING`, `REPLAYING` (on seed), `FAILED`, or container stopped. |
| `SANDBOX_LIMIT_REACHED` | `409` | Concurrent + active sandboxes reached `sandbox.max-sandboxes`. |
| `MIGRATION_FAILED` | `422` | PostgreSQL rejected the migration SQL; entire transaction is rolled back. |
| `REPLAY_UNAVAILABLE` | `503` | CDC replay started without valid Kafka bootstrap configuration. |
| `INTERNAL_ERROR` | `500` | Docker/container startup or stop failure, seeding failure, or unexpected server error. |

### Parser Warning Codes (`/warnings`)

Emitted when `StreamReplayer` encounters unreadable or unmapped CDC events before SQL execution:

- `UNSUPPORTED_OPERATION`
- `UNSUPPORTED_TABLE`
- `UNREADABLE_EVENT`
- `KEY_ID_MISMATCH`
- `INVALID_EVENT_DATA`

---

## Concurrency, Lifecycle & Cleanup Notes

- **Container startup concurrency**: `SandboxService.createSandbox` reserves capacity atomically under `capacityLock` (`registry.count() + inFlightCreations`) without holding a global lock across `container.start()`.
- **Per-sandbox operations**: `seedSandbox`, `applyMigration`, `controlReplay`, `openEventStream`, and `deleteSandbox` coordinate on the `SandboxRecord` monitor, while `SandboxSeeder.seed` runs JDBC work outside the lock and transitions status atomically to `SEEDED` or `FAILED` (including on runtime failures).
- **Replay status transitions**: `SandboxRecord` uses `AtomicReference<SandboxStatus>` (`compareAndSetStatus`) so background replay failures atomically transition `REPLAYING` → `FAILED` without racing with `stopReplay` or `deleteSandbox`.
- **Resource cleanup**:
  - `DELETE /sandboxes/{sandboxId}` stops any active replay, stops and removes the Testcontainers PostgreSQL container, closes active SSE emitters, and performs best-effort Kafka consumer group deletion in `SandboxCdcReplayer`.
  - On unexpected JVM exit, Testcontainers' Ryuk sidecar removes orphaned containers.
  - `SandboxTelemetry` caps stored SQL errors and parser warnings at 500 entries each.

---

## Testing

From the repository root (with Docker Desktop running for Testcontainers integration tests):

```powershell
# Run full multi-module test suite (replay-mapper + cdc-consumer + backend)
.\mvnw.cmd test

# Run only backend tests
.\mvnw.cmd -pl backend test

# Run unit & MockMvc tests without Docker
.\mvnw.cmd -pl backend "-Dtest=!*IntegrationTest" test
```

Backend test suites cover:
- **Controller / API (`MockMvc`)**: `SandboxControllerTest` (all REST/SSE endpoints, validation, enum errors, `404`/`409`/`422`/`500` error shapes)
- **Service & Lifecycle**: `SandboxServiceLifecycleTest`, `SandboxServiceReplayEngineTest`, `SandboxServiceReplayModeTest`, `SandboxReplayerModeTest`, `SandboxRecordTest`
- **Telemetry & Analysis**: `SandboxTelemetryTest`, `TelemetryReplayListenerTest`, `MigrationImpactAnalyzerTest`
- **Testcontainers Integration**: `SandboxSeederIntegrationTest`, `SandboxMigratorIntegrationTest`, `SandboxReplayerIntegrationTest`
- **Spring Boot Context**: `TestcontainersPostgresManagerApplicationTests`

---

## Known Limitations

- In-memory `SandboxRegistry`: sandbox IDs restart at `sbx-001` after each backend restart (each `SandboxRecord` appends a random 8-char suffix to `replayGroupId` so new sandboxes never reuse old Kafka consumer offsets).
- Single-instance design with no authentication/authorization; intended strictly for local/sandbox development and migration testing.
- `SandboxSeeder` seeds a fixed snapshot dataset (`2` customers, `2` orders); `sourceDatabase` is validated as non-blank for contract compatibility.
