# ShadowBase Java Traffic Generator

This Java tool creates test INSERT, UPDATE, and DELETE changes in the local `shadowbase_prod` PostgreSQL database. Debezium captures them in the `shadowbase.public.orders` Kafka topic.

The generator checks that seeded customer `id=1` exists, creates its own temporary orders, updates them, and deletes them. It does not modify the two seeded sample orders. Each SQL change is committed independently for CDC capture.

## Prerequisites

- Docker Desktop
- Java 21 or newer
- Maven
- The ShadowBase Docker Compose services running
- The `shadowbase-postgres-connector` connector and its task in `RUNNING` state

## Start the services

From the ShadowBase project root, run:

```cmd
docker compose up -d
docker compose ps
```

Register the Debezium connector once if it is not already registered. See the root `README.md` for the Postman request and connector status check.

## Watch the Kafka topic

Open a CMD terminal at the project root and run this before starting the generator:

```cmd
docker compose exec kafka /kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic shadowbase.public.orders --from-beginning
```

The consumer can show earlier records too. Look for the generator's `TRAFFIC_NEW` and `TRAFFIC_UPDATED` statuses. Stop the consumer with Ctrl+C when finished.

## Run the generator

In a second CMD terminal, set the local Compose database credentials and run the generator from its module directory:

```cmd
set "SHADOWBASE_DB_URL=jdbc:postgresql://localhost:5432/shadowbase_prod"
set "SHADOWBASE_DB_USER=postgres"
set "SHADOWBASE_DB_PASSWORD=local_dev_only"
cd traffic-generator
mvn clean compile exec:java -Dexec.args=3
```

The optional argument is the number of temporary orders to create; it must be between 1 and 20. If omitted, the generator creates three. The password above is for the local Docker Compose database only.

The console prints one INSERT, UPDATE, and DELETE for each order. This tool verifies source database changes reaching Kafka; it does not apply them to a sandbox database.
