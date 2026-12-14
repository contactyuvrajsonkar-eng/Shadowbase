# syntax=docker/dockerfile:1

# Build from the repository root so replay-mapper and cdc-consumer are compiled together:
#   docker build -f backend/Dockerfile -t shadowbase-backend .
FROM eclipse-temurin:21-jdk AS build
WORKDIR /workspace

COPY mvnw pom.xml ./
COPY .mvn .mvn
COPY replay-mapper/pom.xml replay-mapper/pom.xml
COPY cdc-consumer/pom.xml cdc-consumer/pom.xml
COPY backend/pom.xml backend/pom.xml

RUN chmod +x mvnw && ./mvnw -B -pl backend -am dependency:go-offline

COPY replay-mapper/src replay-mapper/src
COPY cdc-consumer/src cdc-consumer/src
COPY backend/src backend/src

RUN ./mvnw -B -pl backend -am -DskipTests package

FROM eclipse-temurin:21-jre
WORKDIR /app

COPY --from=build /workspace/backend/target/testcontainers-postgres-manager-0.0.1-SNAPSHOT.jar app.jar

EXPOSE 8080

ENV SERVER_PORT=8080 \
    SANDBOX_REPLAY_MODE=simulator \
    KAFKA_BOOTSTRAP_SERVERS=kafka:9092

ENTRYPOINT ["java", "-jar", "/app/app.jar"]
