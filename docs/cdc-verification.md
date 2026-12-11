# Debezium CDC Verification

## Configuration

- Connector: `shadowbase-postgres-connector`
- Connector REST API: `http://localhost:8083`
- Kafka topics: `shadowbase.public.customers` and `shadowbase.public.orders`
- The included Docker Compose configuration sets `VALUE_CONVERTER_SCHEMAS_ENABLE=false`.

Start Docker Compose from the project root, register the connector using `infra/kafka/register-postgres.json` if it is not registered yet, then check that the connector and its task report `RUNNING`:

```cmd
docker compose up -d
curl.exe -s http://localhost:8083/connectors/shadowbase-postgres-connector/status
```

## Verify order events

In one CMD terminal, start a consumer before generating the smoke-test changes:

```cmd
docker compose exec kafka /kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic shadowbase.public.orders --from-beginning
```

In a second CMD terminal at the project root, run the SQL smoke test:

```cmd
type scripts\cdc-smoke-test.sql | docker compose exec -T postgres psql -U postgres -d shadowbase_prod -f -
```

Find the new events by their test statuses. The order stream should show an insert (`op: c`) with `CDC_TEST`, an update (`op: u`) with `CDC_UPDATED`, then a delete (`op: d`). Stop the consumer with Ctrl+C after observing them. Older records may appear because the command reads from the beginning.

## Verify customer events

Repeat the consumer command for the `shadowbase.public.customers` topic, then run the SQL smoke test again. The test inserts a customer with a unique `cdc-test-...` email and deletes it; expect `op: c` and `op: d` for that test row.

## Event format and replay boundary

With schemas disabled, the Debezium operation and row images are top-level fields (`op`, `before`, `after`, `source`), rather than nested under `payload`. PostgreSQL Decimal values can be emitted as Base64-encoded bytes and must be decoded using the column scale. A delete can be followed by a null-valued tombstone, which is not a second row change.

The replay-mapper prototype currently expects a schema/payload-style event map. Normalize the flat connector record before passing it to that mapper. The smoke test verifies source-to-Kafka capture; it does not prove that events have been applied to a sandbox database.
