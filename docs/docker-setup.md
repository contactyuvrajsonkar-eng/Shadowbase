# ShadowBase Docker & Stable Backend Setup Guide

This guide covers everything needed to run the ShadowBase infrastructure (`postgres`, `kafka`, `connect`) and the Spring Boot backend reliably on a local workstation or via Docker.

---

## 1. Prerequisites

- **Docker Desktop** (Windows/macOS) or **Docker Engine + Compose v2** (Linux), running with status **Engine running**
- **JDK 21** (required when running or building via Maven Wrapper on the host)
- Available local ports:
  - `5432` — Source PostgreSQL (`shadowbase_prod`)
  - `9092`, `9093` — Apache Kafka (KRaft broker + controller)
  - `8083` — Debezium Connect REST API
  - `8080` — ShadowBase Spring Boot backend (`/api/v1`)
  - `5173` — Frontend Vite dev server (optional)

> **Important for Testcontainers:** Every sandbox created via `POST /api/v1/sandboxes` starts an ephemeral `postgres:17-alpine` container via Docker. Make sure Docker Desktop is **running and not paused** (a paused engine returns HTTP `503` to Testcontainers).

---

## 2. Start the Infrastructure Stack (`docker-compose.yml`)

From the repository root (`d:\Shadowbase AG`):

```powershell
docker compose up -d
docker compose ps
```

Verify that:
- `postgres` is `healthy` (`shadowbase_prod` initialized from `infra/postgres/init/01-schema.sql` with `customers`, `orders`, replication role `debezium`, and publication `shadowbase_publication`).
- `kafka` (Debezium Kafka 3.7 KRaft) is running on ports `9092` and `9093`.
- `connect` (Debezium Connect 3.7 with `VALUE_CONVERTER_SCHEMAS_ENABLE=false`) is listening on `http://localhost:8083`.

### Windows `hosts` File Note (for CDC mode from the host)

`docker-compose.yml` configures `KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka:9092`.  
When the backend or `cdc-consumer` runs directly on Windows outside Compose, add this mapping to `C:\Windows\System32\drivers\etc\hosts` (as Administrator):

```text
127.0.0.1 kafka
```

---

## 3. Register the Debezium PostgreSQL Connector

Register `shadowbase-postgres-connector` once against Debezium Connect (`infra/kafka/register-postgres.json`):

**PowerShell:**
```powershell
Invoke-RestMethod `
  -Method Post `
  -Uri "http://localhost:8083/connectors" `
  -ContentType "application/json" `
  -InFile "infra/kafka/register-postgres.json"
```

**Or `curl.exe`:**
```cmd
curl.exe -X POST http://localhost:8083/connectors -H "Content-Type: application/json" --data-binary "@infra/kafka/register-postgres.json"
```

Verify both the connector and task report `RUNNING`:

```cmd
curl.exe -s http://localhost:8083/connectors/shadowbase-postgres-connector/status
```

---

## 4. Run the Backend

### Option A (Recommended): Run on Host with Maven Wrapper

Running the backend on the host gives direct access to Docker Desktop (`npipe:////./pipe/docker_engine` on Windows or `/var/run/docker.sock` on Linux/macOS) for Testcontainers.

**Simulator mode (default — no Kafka required):**
```powershell
.\mvnw.cmd -pl backend -am spring-boot:run
```

**CDC mode (reads Debezium topics `shadowbase.public.customers` & `shadowbase.public.orders`):**
```powershell
.\mvnw.cmd -pl backend -am -DskipTests package
java -jar backend\target\testcontainers-postgres-manager-0.0.1-SNAPSHOT.jar --sandbox.replay.mode=cdc
```

### Option B: Build and Run Backend as a Docker Container

Build the multi-module backend image from the **repository root** using [`backend/Dockerfile`](../backend/Dockerfile):

```powershell
docker build -f backend/Dockerfile -t shadowbase-backend .
```

Run the container with the Docker socket mounted (required so Testcontainers inside the container can spawn sibling PostgreSQL sandbox containers) and connected to the Compose network:

```powershell
# Find the Compose network name first (e.g. shadowbaseag_default)
docker network ls

# Run in simulator mode
docker run --rm -p 8080:8080 `
  -v /var/run/docker.sock:/var/run/docker.sock `
  --name shadowbase-backend `
  shadowbase-backend

# Or run in CDC mode attached to the Compose network
docker run --rm -p 8080:8080 `
  --network <compose_network_name> `
  -v /var/run/docker.sock:/var/run/docker.sock `
  -e SANDBOX_REPLAY_MODE=cdc `
  -e KAFKA_BOOTSTRAP_SERVERS=kafka:9092 `
  --name shadowbase-backend `
  shadowbase-backend
```

> **Linux/Docker-in-Docker note:** When running Testcontainers from inside a container (`Option B`), Testcontainers must reach the spawned sibling container's mapped host port. On Docker Desktop (Windows/macOS), set `-e TESTCONTAINERS_HOST_OVERRIDE=host.docker.internal` if needed.

---

## 5. Verify Backend Health & End-to-End Flow

1. **Check backend health and Docker reachability:**
   ```powershell
   Invoke-RestMethod -Uri "http://localhost:8080/api/v1/health?refreshDocker=true"
   ```
   Expected response (`200 OK`):
   ```json
   {
     "status": "UP",
     "dockerAvailable": true,
     "replayMode": "simulator",
     "activeSandboxes": 0,
     "maxSandboxes": 3,
     "timestamp": "2026-12-14T09:35:00Z"
   }
   ```

2. **Create, seed, start replay, and inspect stats:**
   ```powershell
   Invoke-RestMethod -Method Post -Uri "http://localhost:8080/api/v1/sandboxes" -ContentType "application/json" -Body '{"name":"orders-risk-check","sourceDatabase":"shadowbase_prod"}'
   Invoke-RestMethod -Method Post -Uri "http://localhost:8080/api/v1/sandboxes/sbx-001/seed" -ContentType "application/json" -Body '{"mode":"snapshot"}'
   Invoke-RestMethod -Method Post -Uri "http://localhost:8080/api/v1/sandboxes/sbx-001/replay" -ContentType "application/json" -Body '{"action":"START"}'
   Invoke-RestMethod -Uri "http://localhost:8080/api/v1/sandboxes/sbx-001/stats"
   ```

3. **Generate CDC traffic (in CDC mode):**
   ```cmd
   type scripts\cdc-smoke-test.sql | docker compose exec -T postgres psql -U postgres -d shadowbase_prod -f -
   ```
   Then inspect `GET /api/v1/sandboxes/sbx-001/metrics`, `/warnings`, `/errors`, and `/stats`.

4. **Frontend pairing:** Copy [`frontend.env`](../frontend.env) to `frontend/.env` (`VITE_SANDBOX_ID=sbx-001`); Vite proxies `/api` to `http://localhost:8080`.

---

## 6. Graceful Shutdown & Teardown

- Stopping the Spring Boot backend (`Ctrl+C` or `SIGTERM`, configured with `server.shutdown=graceful`) stops active replays, closes SSE streams, stops/removes active sandbox containers, and performs best-effort Kafka consumer group cleanup.
- Testcontainers' Ryuk sidecar also cleans up orphaned sandbox containers if the JVM exits unexpectedly.
- Stop infrastructure services without deleting `shadowbase_prod` data:
  ```cmd
  docker compose stop
  ```
- Full clean reset (removes containers and `postgres_data` volume):
  ```cmd
  docker compose down -v
  ```

---

## 7. Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `GET /api/v1/health` shows `"dockerAvailable": false` or `POST /sandboxes` fails with `500` | Docker Desktop is stopped or manually paused (`Status 503`) | Start or **Unpause** Docker Desktop, then verify `GET /api/v1/health?refreshDocker=true`. |
| CDC replay fails to resolve `kafka:9092` on Windows | Missing hosts entry for advertised listener `kafka` | Add `127.0.0.1 kafka` to `C:\Windows\System32\drivers\etc\hosts`. |
| Port `8080` already in use | Another process is bound to `8080` | Run with `--server.port=18081` (or `-p 18081:8080` in Docker). |
| `409 SANDBOX_LIMIT_REACHED` | `sandbox.max-sandboxes` (default `3`) reached | Delete an unused sandbox (`DELETE /api/v1/sandboxes/{id}`) or raise `--sandbox.max-sandboxes=...`. |
| Stale replication slot after recreating `postgres` | Compose volume mismatch | Run `docker compose down -v` and `docker compose up -d`, then re-register `infra/kafka/register-postgres.json`. |
