package com.internship.testcontainers_postgres_manager.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import com.internship.testcontainers_postgres_manager.dto.CreateSandboxRequest;
import com.internship.testcontainers_postgres_manager.dto.MigrationRequest;
import com.internship.testcontainers_postgres_manager.dto.ParserWarningsResponse;
import com.internship.testcontainers_postgres_manager.dto.ReplayAction;
import com.internship.testcontainers_postgres_manager.dto.ReplayRequest;
import com.internship.testcontainers_postgres_manager.dto.ReplayStatsResponse;
import com.internship.testcontainers_postgres_manager.dto.SandboxResponse;
import com.internship.testcontainers_postgres_manager.dto.SandboxStatus;
import com.internship.testcontainers_postgres_manager.dto.SeedRequest;
import com.internship.testcontainers_postgres_manager.exception.ApiException;
import com.shadowbase.cdc.replay.CdcRecord;
import com.shadowbase.cdc.replay.ParserWarning;

/**
 * Unit tests for SandboxService lifecycle transitions, error recovery, warnings/stats queries,
 * and SandboxCdcReplayer cleanup without requiring Docker or Kafka.
 */
class SandboxServiceLifecycleTest {

    private final SandboxRegistry registry = new SandboxRegistry();
    private final SandboxEventStreamer events = new SandboxEventStreamer();
    private final SandboxReplayer simulator = new SandboxReplayer(1000);

    @AfterEach
    void tearDown() {
        simulator.destroy();
        events.destroy();
    }

    private static PostgreSQLContainer runningContainer() {
        return new PostgreSQLContainer(DockerImageName.parse("postgres:17-alpine")) {
            @Override
            public boolean isRunning() {
                return true;
            }

            @Override
            public void stop() {
            }
        };
    }

    @Test
    void seedSandbox_runtimeFailure_transitionsStatusToFailedInsteadOfStayingSeeding() {
        SandboxSeeder failingSeeder = new SandboxSeeder() {
            @Override
            public Map<String, Integer> seed(PostgreSQLContainer container) throws SQLException {
                throw new IllegalStateException("container disappeared");
            }
        };
        SandboxCdcReplayer cdc = new SandboxCdcReplayer("localhost:9092", 10, 1000);
        SandboxService service = new SandboxService(registry, failingSeeder, new SandboxMigrator(),
                simulator, cdc, events, "simulator", "postgres:17-alpine", "sandbox_db", "sandbox_user", 3);

        SandboxRecord record = new SandboxRecord("sbx-001", "demo", Instant.now(),
                runningContainer(), SandboxStatus.CREATED);
        registry.add(record);

        ApiException ex = assertThrows(ApiException.class,
                () -> service.seedSandbox("sbx-001", new SeedRequest("snapshot")));

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, ex.getStatus());
        assertEquals(SandboxStatus.FAILED, record.getStatus());
    }

    @Test
    void failedSandbox_rejectsMigrationsAndReplayStart() {
        SandboxCdcReplayer cdc = new SandboxCdcReplayer("localhost:9092", 10, 1000);
        SandboxService service = new SandboxService(registry, new SandboxSeeder(), new SandboxMigrator(),
                simulator, cdc, events, "simulator", "postgres:17-alpine", "sandbox_db", "sandbox_user", 3);

        SandboxRecord record = new SandboxRecord("sbx-001", "demo", Instant.now(),
                runningContainer(), SandboxStatus.FAILED);
        registry.add(record);

        ApiException migEx = assertThrows(ApiException.class,
                () -> service.applyMigration("sbx-001", new MigrationRequest("SELECT 1;")));
        assertEquals(HttpStatus.CONFLICT, migEx.getStatus());
        assertEquals("SANDBOX_NOT_READY", migEx.getCode());

        ApiException replayEx = assertThrows(ApiException.class,
                () -> service.controlReplay("sbx-001", new ReplayRequest(ReplayAction.START)));
        assertEquals(HttpStatus.CONFLICT, replayEx.getStatus());
        assertEquals("SANDBOX_NOT_READY", replayEx.getCode());
    }

    @Test
    void startReplay_restoresPreviousStatusIfEngineStartThrows() {
        SandboxCdcReplayer failingCdc = new SandboxCdcReplayer("", 10, 1000);
        SandboxService service = new SandboxService(registry, new SandboxSeeder(), new SandboxMigrator(),
                simulator, failingCdc, events, "cdc",
                "postgres:17-alpine", "sandbox_db", "sandbox_user", 3);

        SandboxRecord record = new SandboxRecord("sbx-001", "demo", Instant.now(),
                runningContainer(), SandboxStatus.SEEDED);
        registry.add(record);

        ApiException ex = assertThrows(ApiException.class,
                () -> service.controlReplay("sbx-001", new ReplayRequest(ReplayAction.START)));

        assertEquals(HttpStatus.SERVICE_UNAVAILABLE, ex.getStatus());
        assertEquals("REPLAY_UNAVAILABLE", ex.getCode());
        assertEquals(SandboxStatus.SEEDED, record.getStatus());
    }

    @Test
    void deleteSandbox_invokesBestEffortKafkaGroupCleanup_evenWhenCleanupFails() {
        List<String> deletedGroups = new ArrayList<>();
        AtomicBoolean shouldFail = new AtomicBoolean(true);
        SandboxCdcReplayer cdc = new SandboxCdcReplayer("localhost:9092", 10, 1000, (bootstrap, group) -> {
            deletedGroups.add(group);
            if (shouldFail.get()) {
                throw new RuntimeException("kafka offline");
            }
        });
        SandboxService service = new SandboxService(registry, new SandboxSeeder(), new SandboxMigrator(),
                simulator, cdc, events, "cdc", "postgres:17-alpine", "sandbox_db", "sandbox_user", 3);

        SandboxRecord record = new SandboxRecord("sbx-001", "demo", Instant.now(),
                runningContainer(), SandboxStatus.SEEDED);
        registry.add(record);

        service.deleteSandbox("sbx-001");

        assertEquals(List.of(record.getReplayGroupId()), deletedGroups);
        assertTrue(registry.find("sbx-001").isEmpty());
        assertFalse(cdc.isRunning("sbx-001"));
    }

    @Test
    void getWarningsAndGetStats_returnTelemetryDataAndValidateLimit() {
        SandboxCdcReplayer cdc = new SandboxCdcReplayer("localhost:9092", 10, 1000);
        SandboxService service = new SandboxService(registry, new SandboxSeeder(), new SandboxMigrator(),
                simulator, cdc, events, "simulator", "postgres:17-alpine", "sandbox_db", "sandbox_user", 3);

        SandboxRecord record = new SandboxRecord("sbx-001", "demo", Instant.now(),
                runningContainer(), SandboxStatus.REPLAYING);
        record.getTelemetry().markReplayStarted();
        record.getTelemetry().recordSuccess(25);
        record.getTelemetry().recordWarning(ParserWarning.from(
                new CdcRecord("shadowbase.public.orders", 0, 9L, "{}", "{}"),
                "orders",
                "Unsupported Debezium operation: t"));
        registry.add(record);

        ParserWarningsResponse warnings = service.getWarnings("sbx-001", 10);
        assertEquals("sbx-001", warnings.sandboxId());
        assertEquals(1, warnings.items().size());
        assertEquals("UNSUPPORTED_OPERATION", warnings.items().get(0).code());

        ReplayStatsResponse stats = service.getStats("sbx-001");
        assertEquals("sbx-001", stats.sandboxId());
        assertEquals(SandboxStatus.REPLAYING, stats.status());
        assertEquals(1L, stats.appliedCount());
        assertEquals(1L, stats.warnedCount());

        ApiException badLimit = assertThrows(ApiException.class, () -> service.getWarnings("sbx-001", 0));
        assertEquals(HttpStatus.BAD_REQUEST, badLimit.getStatus());
        assertEquals("VALIDATION_ERROR", badLimit.getCode());
    }

    @Test
    void createSandbox_containerConstructionFailure_releasesInFlightCapacityReservation() {
        SandboxCdcReplayer cdc = new SandboxCdcReplayer("localhost:9092", 10, 1000);
        AtomicInteger calls = new AtomicInteger();
        SandboxService service = new SandboxService(
                registry, new SandboxSeeder(), new SandboxMigrator(),
                simulator, cdc, events, "simulator",
                "postgres:17-alpine", "sandbox_db", "sandbox_user", 1,
                () -> {
                    if (calls.incrementAndGet() == 1) {
                        throw new IllegalArgumentException("invalid container config");
                    }
                    return new PostgreSQLContainer(DockerImageName.parse("postgres:17-alpine")) {
                        @Override
                        public void start() {
                        }

                        @Override
                        public String getContainerId() {
                            return "cid-001";
                        }

                        @Override
                        public String getHost() {
                            return "localhost";
                        }

                        @Override
                        public Integer getMappedPort(int originalPort) {
                            return 5432;
                        }

                        @Override
                        public String getJdbcUrl() {
                            return "jdbc:postgresql://localhost:5432/sandbox_db";
                        }
                    };
                });

        ApiException failure = assertThrows(ApiException.class,
                () -> service.createSandbox(new CreateSandboxRequest("first", "shadowbase_prod")));
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, failure.getStatus());
        assertEquals(0, registry.count());

        // With maxSandboxes=1, this would fail with 409 SANDBOX_LIMIT_REACHED if inFlightCreations leaked.
        SandboxResponse created = service.createSandbox(new CreateSandboxRequest("second", "shadowbase_prod"));
        assertEquals("sbx-001", created.sandboxId());
        assertEquals(1, registry.count());
    }

    @Test
    void destroy_stopsContainersAndCleansUpAllSandboxesOnShutdown() {
        List<String> deletedGroups = new ArrayList<>();
        SandboxCdcReplayer cdc = new SandboxCdcReplayer("localhost:9092", 10, 1000,
                (bootstrap, group) -> deletedGroups.add(group));
        SandboxService service = new SandboxService(registry, new SandboxSeeder(), new SandboxMigrator(),
                simulator, cdc, events, "cdc", "postgres:17-alpine", "sandbox_db", "sandbox_user", 3);

        AtomicBoolean stopped = new AtomicBoolean(false);
        try (PostgreSQLContainer container = new PostgreSQLContainer(DockerImageName.parse("postgres:17-alpine")) {
            @Override
            public boolean isRunning() {
                return true;
            }

            @Override
            public void stop() {
                stopped.set(true);
            }
        }) {
            SandboxRecord record = new SandboxRecord("sbx-001", "demo", Instant.now(),
                    container, SandboxStatus.SEEDED);
            registry.add(record);

            service.destroy();

            assertTrue(stopped.get());
            assertTrue(registry.find("sbx-001").isEmpty());
            assertEquals(List.of(record.getReplayGroupId()), deletedGroups);
        }
    }

    @Test
    void invalidConfiguration_isRejectedAtStartup() {
        SandboxCdcReplayer cdc = new SandboxCdcReplayer("localhost:9092", 10, 1000);
        assertThrows(IllegalArgumentException.class, () -> new SandboxService(
                registry, new SandboxSeeder(), new SandboxMigrator(),
                simulator, cdc, events, "simulator", "postgres:17-alpine", "sandbox_db", "sandbox_user", 0));
        assertThrows(IllegalArgumentException.class, () -> new SandboxService(
                registry, new SandboxSeeder(), new SandboxMigrator(),
                simulator, cdc, events, "simulator", " ", "sandbox_db", "sandbox_user", 3));
    }
}
