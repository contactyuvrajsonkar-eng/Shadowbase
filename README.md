# ShadowBase

ShadowBase is a zero-downtime schema migration sandbox. It captures changes from a mock PostgreSQL production database using Debezium and streams them to Kafka.

## Architecture

```mermaid
flowchart LR
  source["Mock PostgreSQL<br/>shadowbase_prod"] -->|WAL CDC| debezium["Debezium PostgreSQL connector"]
  debezium --> kafka["Kafka topics<br/>shadowbase.public.customers<br/>shadowbase.public.orders"]
  kafka --> loop["KafkaReplayLoop<br/>one consumer group per sandbox"]
  loop --> stream["StreamReplayer<br/>event parsing and best-effort cross-topic ordering"]
  stream --> cycle["ReplayCycle<br/>sandbox JDBC transaction, then Kafka offset commit"]
  cycle --> sandbox["Sandbox PostgreSQL<br/>Testcontainers"]
  api["Spring Boot sandbox API"] --> service["SandboxService"]
  service --> mode{"sandbox.replay.mode"}
  mode -->|"simulator (default)"| simulator["Simulator replay engine"]
  mode -->|"cdc"| cdc["SandboxCdcReplayer"]
  cdc --> loop
  simulator --> sandbox
```

In CDC mode, each sandbox replays Debezium events into its own PostgreSQL container. The backend defaults to the simulator; set sandbox.replay.mode=cdc to select the Kafka replay engine. Kafka offsets are committed only after the sandbox database transaction succeeds.

## Migration Impact Warning

The migration endpoint uses JSqlParser AST analysis to detect dropped columns. After at least 5 successful simulator statements have referenced a column, dropping it adds a non-blocking warning to the migration response. The count is sandbox-local replay-demo telemetry, not production query statistics; PostgreSQL remains responsible for migration validity.

## Local Setup and CDC Verification

### Prerequisites

- Docker Desktop
- Postman

### Start the services

Run these commands from the project root:

```cmd
docker compose up -d
docker compose ps
```

PostgreSQL should show as healthy, and Kafka and Debezium Connect should be running.

### Register the Debezium connector

In Postman, create a `POST` request:

- URL: `http://localhost:8083/connectors`
- Body: Select **raw JSON** and paste the contents of `infra/kafka/register-postgres.json`.

Register the connector once. If it is already registered, skip this step and check its status.

### Check connector status

Run this command in CMD:

```cmd
curl.exe -s http://localhost:8083/connectors/shadowbase-postgres-connector/status
```

The connector and its task should show `RUNNING`.

### Read CDC events from Kafka

Run this command from the project root:

```cmd
docker compose exec kafka /kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic shadowbase.public.orders --from-beginning
```

The supplied connector uses schema-less JSON. Check the event's top-level `op` field (or `payload.op` if schemas are enabled).

- `r`: snapshot event
- `c`: insert event
- `u`: update event
- `d`: delete event

A `null` record after a delete may appear as a Kafka tombstone.

### Stop the services

```cmd
docker compose stop
```

This stops the services without removing the database volume.

## End-to-End CDC Replay Demo

This flow sends PostgreSQL changes through Debezium and Kafka into a disposable sandbox database.

1. Start the local infrastructure and check that the connector and its task are both RUNNING. Keep the services running during the demo.
2. Use a JDK that supports Java 21 and run the following in CMD from the repository root. The local broker advertises `kafka:9092`. The hosts file maps `kafka` to loopback for this JVM only. Omit the hosts option for remote brokers or a backend running inside Docker.

    ```cmd
    mvnw.cmd -pl backend -am -DskipTests package
    java "-Djdk.net.hosts.file=infra/kafka/local-jvm.hosts" -jar backend\target\testcontainers-postgres-manager-0.0.1-SNAPSHOT.jar --sandbox.replay.mode=cdc --sandbox.replay.kafka.bootstrap-servers=127.0.0.1:9092 --server.address=127.0.0.1
    ```

If port 8080 is already in use, append --server.port=18081 to the Java command and use port 18081 in the curl URLs below.

3. In another CMD terminal, create a sandbox and copy the seed snapshot. Use the returned sandboxId in the following requests:

    curl.exe -X POST http://localhost:8080/api/v1/sandboxes -H "Content-Type: application/json" -d "{\"name\":\"orders-demo\",\"sourceDatabase\":\"shadowbase_prod\"}"
    curl.exe -X POST http://localhost:8080/api/v1/sandboxes/sbx-001/seed -H "Content-Type: application/json" -d "{\"mode\":\"snapshot\"}"
    curl.exe -X POST http://localhost:8080/api/v1/sandboxes/sbx-001/replay -H "Content-Type: application/json" -d "{\"action\":\"START\"}"

4. In a third CMD terminal, generate one order's insert, update, and delete events in the local source database:

    set "SHADOWBASE_DB_USER=postgres"
    set "SHADOWBASE_DB_PASSWORD=local_dev_only"
    cd traffic-generator
    mvn compile exec:java -Dexec.args=1

Use the local password configured in docker-compose.yml if it differs. Then check replay metrics and errors:

    curl.exe http://localhost:8080/api/v1/sandboxes/sbx-001/metrics
    curl.exe http://localhost:8080/api/v1/sandboxes/sbx-001/errors

A new sandbox has its own Kafka consumer group and begins at the earliest retained topic offsets, so the replay count may include older events as well as the event just generated.

Stop replay and remove the temporary database when finished:

    curl.exe -X POST http://localhost:8080/api/v1/sandboxes/sbx-001/replay -H "Content-Type: application/json" -d "{\"action\":\"STOP\"}"
    curl.exe -X DELETE http://localhost:8080/api/v1/sandboxes/sbx-001

The merged repository test suite was verified from the root with mvnw.cmd test: 95 tests passed across replay-mapper, cdc-consumer, and backend. A live local CDC check also replayed 18 events with zero errors.

## Replay Mapper Prototype

The `replay-mapper` module converts deserialized Debezium PostgreSQL records into parameterized SQL plans.

Supported source: `shadowbase_prod.public`  
Supported tables: `customers` and `orders`

- `c` (create) and `r` (snapshot read) map to UPSERT.
- `u` (update) maps to UPDATE using the row's primary key.
- `d` (delete) maps to DELETE using the Kafka key.
- A null Kafka value (tombstone) is ignored.
- Debezium Decimal values are decoded using the scale in the event schema.

`DebeziumReplayService.replayAndCommitDatabase()` executes a mapped plan using a caller-provided sandbox JDBC connection with auto-commit disabled. For mapped events, it commits the database transaction after successful execution and rolls it back on mapping or SQL failure. A tombstone returns an empty result without executing SQL. This helper does not own Kafka offsets. In the integrated CDC path, KafkaReplayLoop uses ReplayCycle to commit offsets only after the sandbox database transaction succeeds.

To run the manual demo from the project root:

```cmd
cd replay-mapper
mvn clean test-compile
java -cp "target\test-classes;target\classes" com.shadowbase.replay.MapperDemo
```
