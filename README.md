# ShadowBase

ShadowBase is a zero-downtime schema migration sandbox. It captures changes from a mock PostgreSQL production database using Debezium and streams them to Kafka.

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

The topic contains order change events. Check the event's `payload.op` field:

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

## Replay Mapper Prototype

The `replay-mapper` module converts deserialized Debezium PostgreSQL records into parameterized SQL plans.

Supported source: `shadowbase_prod.public`  
Supported tables: `customers` and `orders`

- `c` (create) and `r` (snapshot read) map to UPSERT.
- `u` (update) maps to UPDATE using the row's primary key.
- `d` (delete) maps to DELETE using the Kafka key.
- A null Kafka value (tombstone) is ignored.
- Debezium Decimal values are decoded using the scale in the event schema.

The module currently creates SQL plans; Kafka consumption and SQL execution against PostgreSQL are not implemented here.

To run the manual demo from the project root:

```cmd
cd replay-mapper
mvn clean test-compile
java -cp "target\test-classes;target\classes" com.shadowbase.replay.MapperDemo
```


# ShadowBase

**ShadowBase** is a zero-downtime database schema migration sandbox designed to capture, stream, and process database changes using Change Data Capture (CDC).

The project uses PostgreSQL as a source database, Debezium to capture database changes, and Apache Kafka to stream CDC events. It also includes a Java-based Traffic Generator and a Debezium SQL Mapper prototype for converting CDC events into parameterized SQL operations.

## Features

- PostgreSQL database setup with sample customers and orders.
- Real-time Change Data Capture using Debezium.
- Kafka-based CDC event streaming.
- Java Traffic Generator for INSERT, UPDATE, and DELETE operations.
- Debezium SQL Mapper for generating parameterized SQL plans.
- Support for customer and order records.
- Handling of snapshot, insert, update, delete, and tombstone events.
- Automated unit tests using JUnit 5.
- Docker Compose-based local environment.

## Technology Stack

| Technology | Purpose |
|---|---|
| Java 21 | Backend utilities and SQL Mapper |
| PostgreSQL 17 | Source database |
| Apache Kafka | Event streaming |
| Debezium 3.7 | Change Data Capture |
| Docker Compose | Container management |
| Maven | Build and dependency management |
| JUnit 5 | Unit testing |
| JDBC | Database connectivity |

## Project Structure

```text
ShadowBase/
│
├── docker-compose.yml
├── README.md
│
├── infra/
│   ├── kafka/
│   │   └── register-postgres.json
│   └── postgres/
│       └── init/
│           └── 01-schema.sql
│
├── replay-mapper/
│   ├── pom.xml
│   └── src/
│       ├── main/java/
│       │   └── com/shadowbase/replay/
│       │       └── DebeziumSqlMapper.java
│       └── test/java/
│           └── com/shadowbase/replay/
│               ├── DebeziumSqlMapperTest.java
│               └── MapperDemo.java
│
├── traffic-generator/
│   ├── pom.xml
│   ├── README.md
│   └── src/main/java/
│       └── com/shadowbase/traffic/
│           └── TrafficGenerator.java
│
├── docs/
│   ├── api-contract.md
│   ├── cdc-replay-design.md
│   └── cdc-verification.md
│
└── scripts/
    └── cdc-smoke-test.sql
```

## Prerequisites

Before running the project, install:

- Docker Desktop
- Java 21 or newer
- Apache Maven
- Postman (for connector registration)

## 1. Start Project Services

Run the following commands from the project root:

```bash
docker compose up -d
docker compose ps
```

The following services will start:

- PostgreSQL
- Apache Kafka
- Debezium Kafka Connect

PostgreSQL should become healthy before proceeding.

## 2. Register Debezium Connector

Register the PostgreSQL connector using Postman.

**Method:** POST

**URL:**
```text
http://localhost:8083/connectors
```

Select Body → raw → JSON and paste the contents of:

```text
infra/kafka/register-postgres.json
```

The connector captures changes from the PostgreSQL database and publishes them to Kafka topics.

## 3. Verify Connector Status

Run:

```bash
curl.exe -s http://localhost:8083/connectors/shadowbase-postgres-connector/status
```

The connector and its task should show `RUNNING`.

## 4. Consume CDC Events

Run the following command to read order events from Kafka:

```bash
docker compose exec kafka /kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic shadowbase.public.orders --from-beginning
```

Debezium operation codes:

| Operation | Description |
|---|---|
| r | Snapshot |
| c | Insert |
| u | Update |
| d | Delete |

A null Kafka value after a delete is known as a tombstone.

## 5. Traffic Generator

The Traffic Generator is a Java application that generates test database operations.

It performs:

1. INSERT – Creates a new test order.
2. UPDATE – Updates the order status and amount.
3. DELETE – Deletes the generated test order.

Debezium captures these database changes and publishes them to the Kafka topic:

```text
shadowbase.public.orders
```

### Run Traffic Generator

Open a new terminal from the project root.

Set the database password in Windows CMD:

```cmd
set SHADOWBASE_DB_PASSWORD=local_dev_only
```

Navigate to the module:

```cmd
cd traffic-generator
```

Build and execute:

```cmd
mvn clean compile exec:java
```

By default, it generates three test orders.

You can also specify the number of test orders (1–20):

```cmd
mvn exec:java -Dexec.args="5"
```

The generator creates and deletes its own test records without changing the seeded sample orders.

## 6. Replay Mapper

The Replay Mapper is a Java prototype that converts deserialized Debezium PostgreSQL records into parameterized SQL plans.

**Supported Database:** `shadowbase_prod`

**Supported Schema:** `public`

**Supported Tables:**
- customers
- orders

### Supported Operations

| CDC Event | SQL Operation |
|---|---|
| Snapshot (r) | UPSERT |
| Insert (c) | UPSERT |
| Update (u) | UPDATE |
| Delete (d) | DELETE |
| Tombstone | Ignored |

Additional capabilities:

- Validates the source database, schema, and table.
- Uses Kafka record keys for delete operations.
- Decodes Debezium Decimal values.
- Preserves decimal precision using BigDecimal.
- Uses parameterized SQL plans.

### Run Mapper Tests

From the project root:

```bash
cd replay-mapper
mvn clean test
```

### Run Manual Mapper Demo

```bash
mvn test-compile
java -cp "target\test-classes;target\classes" com.shadowbase.replay.MapperDemo
```

## 7. Documentation

Additional technical documentation is available in the `docs/` directory.

- `api-contract.md` – Proposed API endpoints and response structures.
- `cdc-replay-design.md` – CDC event processing and SQL replay design.
- `cdc-verification.md` – Debezium CDC verification details.

## Current Implementation Status

The current project includes a working local PostgreSQL–Debezium–Kafka CDC setup, a Java traffic generator, and a tested SQL mapping prototype.

**Important:** The Replay Mapper currently generates SQL plans only. Kafka event consumption and SQL execution against a sandbox database are not yet implemented.

The documented API contract is proposed for team review and should not be considered a fully implemented API.

## Stop Services

To stop the containers without deleting the PostgreSQL data volume:

```bash
docker compose stop
```

To stop and remove containers:

```bash
docker compose down
```

---

**Project:** ShadowBase  
**Focus:** Database Migration, Change Data Capture, and Event Streaming
```