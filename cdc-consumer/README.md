# ShadowBase CDC Test Consumer

A small Java application that reads Debezium change events for ShadowBase tables from Kafka.

It prints each event in two formats:
- The original event received from Kafka.
- The event translated into standard Java values.

This is the first step toward the CDC-to-sandbox replay workflow described in [`docs/cdc-replay-design.md`](docs/cdc-replay-design.md).

## 1. What This Application Does

- Connects to the Kafka topics `shadowbase.public.customers` and `shadowbase.public.orders`.
- Reads messages from the beginning of each topic every time it runs. It does not save or reuse consumer offsets.
- Uses `DebeziumParser` to process:
  - Insert and snapshot events (`r`, `c`)
  - Update events (`u`)
  - Delete events (`d`)
  - Tombstone messages (ignored)
- Converts selected field values into Java types:
  - IDs → `Long`
  - `created_at` → `OffsetDateTime`
  - `total_amount` → `BigDecimal` (to preserve decimal precision)

## 2. Prerequisites

Before running the application, make sure you have:

- Java 21
- Docker Desktop
- The ShadowBase Docker stack running
- The Debezium connector in the `RUNNING` state

Start the ShadowBase stack with:

```cmd
docker compose up -d
```

### Windows hosts file configuration

Kafka advertises its address as `kafka:9092`. Your Windows machine may not recognize the hostname `kafka` by default.

Add this line to the Windows hosts file:

```text
127.0.0.1 kafka
```

Hosts file location:

```text
C:\Windows\System32\drivers\etc\hosts
```

## 3. Run the Application

Run these commands from the project directory.

**Option A: Read available events and exit**

```cmd
mvnw compile exec:java
```

The application stops after 20 seconds without receiving a new message.

**Option B: Keep listening for new events**

```cmd
mvnw compile exec:java -Dexec.args="--follow"
```

With `--follow`, the application continues waiting for new events. Press `Ctrl+C` to stop it.

## 4. Kafka Configuration

By default, the application connects to:

```text
localhost:9092
```

To use a different Kafka address, set the `KAFKA_BOOTSTRAP_SERVERS` environment variable before starting the application.

## 5. Run the Tests

Run the parser tests with:

```cmd
mvnw test
```

The tests use sample messages structured like Debezium events. They do not require Kafka or Docker to be running.

## 6. Important Implementation Notes

### Decimal values

The connector sends `NUMERIC` values as Base64-encoded text when using Debezium's default `precise` decimal mode.

For example:

```text
"BNI=" → 12.34
```

The parser decodes this value using scale `2`, which matches the database column type `NUMERIC(10,2)`.

If the connector's decimal mode or database column scale changes, the parsing logic may need to be updated.

### Event structure

The current events carry the schema and the payload. The parser and the replay-mapper read both shapes. DebeziumEventAdapter leaves schema-enabled messages unchanged and wraps schema-less ones, so total_amount (NUMERIC(10,2), scale 2) can still be decoded.

The parser supports both event structures:
- Events without a `payload` wrapper
- Events with a `payload` wrapper

## 7. Current Scope and Next Step

**Current scope:** This application reads, parses, converts, and prints CDC events. It does not apply those events to another database.

**Next step:** Use the parsed events as input for the CDC-to-sandbox replay process.


Tests run from the repo root with mvnw.cmd test, which builds replay-mapper first.
The consumer runs from its own folder with mvnw.cmd compile exec:java.

## Replay into a shadow database (Week 3)

`StreamReplayer` decodes Debezium events with the Java Stream API, orders them (best effort by `source.lsn`, per-partition order always kept), applies each event in its own transaction, and reports every failure. `KafkaReplayLoop` reads the topics with one consumer group and commits the Kafka offsets only after the database commit. A foreign key failure is retried up to 10 times, then the event is skipped and reported. Run `ReplayDemo` against an empty shadow database (never production): see `demo/shadow-schema.sql`.