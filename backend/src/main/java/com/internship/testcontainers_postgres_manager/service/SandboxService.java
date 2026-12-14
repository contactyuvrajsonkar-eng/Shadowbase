package com.internship.testcontainers_postgres_manager.service;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import com.internship.testcontainers_postgres_manager.dto.CreateSandboxRequest;
import com.internship.testcontainers_postgres_manager.dto.MetricsResponse;
import com.internship.testcontainers_postgres_manager.dto.MigrationRequest;
import com.internship.testcontainers_postgres_manager.dto.MigrationResponse;
import com.internship.testcontainers_postgres_manager.dto.ParserWarningsResponse;
import com.internship.testcontainers_postgres_manager.dto.ReplayAction;
import com.internship.testcontainers_postgres_manager.dto.ReplayRequest;
import com.internship.testcontainers_postgres_manager.dto.ReplayResponse;
import com.internship.testcontainers_postgres_manager.dto.ReplayStatsResponse;
import com.internship.testcontainers_postgres_manager.dto.ReplayStatus;
import com.internship.testcontainers_postgres_manager.dto.SandboxResponse;
import com.internship.testcontainers_postgres_manager.dto.SandboxStatus;
import com.internship.testcontainers_postgres_manager.dto.SeedRequest;
import com.internship.testcontainers_postgres_manager.dto.SeedResponse;
import com.internship.testcontainers_postgres_manager.dto.SqlErrorsResponse;
import com.internship.testcontainers_postgres_manager.exception.ApiException;

/**
 * Business logic for sandboxes. The controller calls this class; this class talks to Docker
 * (through Testcontainers), the seeder, the migrator, the replay engine, the event streamer and the registry.
 *
 * <p>The replay engine is chosen once, when the service is created, from sandbox.replay.mode:
 * simulator (the default) uses SandboxReplayer, cdc uses SandboxCdcReplayer.
 */
@Service
public class SandboxService implements DisposableBean {

    private static final Logger log = LoggerFactory.getLogger(SandboxService.class);

    // PostgreSQL always listens on 5432 INSIDE the container
    private static final int POSTGRES_INTERNAL_PORT = 5432;

    // How long a new PostgreSQL container may take to become ready
    private static final Duration START_TIMEOUT = Duration.ofSeconds(120);

    private final SandboxRegistry registry;
    private final SandboxSeeder seeder;
    private final SandboxMigrator migrator;
    private final MigrationImpactAnalyzer migrationImpactAnalyzer = new MigrationImpactAnalyzer();
    private final ReplayEngine replayer; // the engine chosen by sandbox.replay.mode
    private final SandboxEventStreamer events;
    private final String postgresImage;
    private final String databaseName;
    private final String username;
    private final int maxSandboxes;
    private final String replayMode;
    private final Supplier<PostgreSQLContainer> containerFactory;
    private final Object capacityLock = new Object();
    private int inFlightCreations;

    // Constructor injection: Spring passes in the shared objects and reads the settings
    @Autowired
    public SandboxService(SandboxRegistry registry,
                          SandboxSeeder seeder,
                          SandboxMigrator migrator,
                          SandboxReplayer simulator,
                          SandboxCdcReplayer cdcReplayer,
                          SandboxEventStreamer events,
                          @Value("${sandbox.replay.mode:simulator}") String replayMode,
                          @Value("${sandbox.postgres.image}") String postgresImage,
                          @Value("${sandbox.postgres.database}") String databaseName,
                          @Value("${sandbox.postgres.username}") String username,
                          @Value("${sandbox.max-sandboxes}") int maxSandboxes) {
        this(registry, seeder, migrator, simulator, cdcReplayer, events,
                replayMode, postgresImage, databaseName, username, maxSandboxes, null);
    }

    SandboxService(SandboxRegistry registry,
                   SandboxSeeder seeder,
                   SandboxMigrator migrator,
                   SandboxReplayer simulator,
                   SandboxCdcReplayer cdcReplayer,
                   SandboxEventStreamer events,
                   String replayMode,
                   String postgresImage,
                   String databaseName,
                   String username,
                   int maxSandboxes,
                   Supplier<PostgreSQLContainer> containerFactory) {
        if (maxSandboxes < 1) {
            throw new IllegalArgumentException("sandbox.max-sandboxes must be at least 1");
        }
        if (postgresImage == null || postgresImage.isBlank()) {
            throw new IllegalArgumentException("sandbox.postgres.image must not be blank");
        }
        if (databaseName == null || databaseName.isBlank()) {
            throw new IllegalArgumentException("sandbox.postgres.database must not be blank");
        }
        if (username == null || username.isBlank()) {
            throw new IllegalArgumentException("sandbox.postgres.username must not be blank");
        }
        this.registry = registry;
        this.seeder = seeder;
        this.migrator = migrator;
        this.replayer = chooseReplayEngine(replayMode, simulator, () -> cdcReplayer);
        this.replayMode = normalizeReplayMode(replayMode);
        this.events = events;
        this.postgresImage = postgresImage;
        this.databaseName = databaseName;
        this.username = username;
        this.maxSandboxes = maxSandboxes;
        this.containerFactory = containerFactory != null ? containerFactory : this::defaultContainer;
        log.info("Replay engine: {}", this.replayer.getClass().getSimpleName());
    }

    public int getActiveSandboxCount() {
        return registry.count();
    }

    public int getMaxSandboxes() {
        return maxSandboxes;
    }

    public String getReplayMode() {
        return replayMode;
    }

    private static String normalizeReplayMode(String mode) {
        String name = mode == null ? "" : mode.trim();
        if (name.isEmpty() || name.equalsIgnoreCase("simulator")) {
            return "simulator";
        }
        return "cdc";
    }

    private PostgreSQLContainer defaultContainer() {
        return new PostgreSQLContainer(DockerImageName.parse(postgresImage))
                .withDatabaseName(databaseName)
                .withUsername(username)
                .withPassword(UUID.randomUUID().toString())
                .withStartupTimeout(START_TIMEOUT);
    }
    
    public ReplayEngine getReplayer()
    {
        return this.replayer;
    }


    // The one place that reads sandbox.replay.mode: simulator (the default), cdc, or debezium (the same as cdc).
    // The names are not case sensitive. A missing or blank mode means the default, the simulator.
    static ReplayEngine chooseReplayEngine(String mode, ReplayEngine simulator, Supplier<ReplayEngine> cdc) {
        String name = mode == null ? "" : mode.trim();
        if (name.isEmpty() || name.equalsIgnoreCase("simulator")) {
            return simulator;
        }
        if (name.equalsIgnoreCase("cdc") || name.equalsIgnoreCase("debezium")) {
            return cdc.get();
        }
        throw new IllegalArgumentException("Unknown replay mode: " + mode);
    }

    /** Starts a new PostgreSQL container and remembers it. */
    public SandboxResponse createSandbox(CreateSandboxRequest request) {
        synchronized (capacityLock) {
            if (registry.count() + inFlightCreations >= maxSandboxes) {
                // SANDBOX_LIMIT_REACHED is in the API contract (409)
                throw new ApiException(HttpStatus.CONFLICT, "SANDBOX_LIMIT_REACHED",
                        "Maximum of " + maxSandboxes + " sandboxes already running");
            }
            inFlightCreations++;
        }

        boolean registered = false;
        PostgreSQLContainer container = null;

        try {
            try {
                // Build and start the container outside capacityLock, then wait until PostgreSQL is ready
                container = containerFactory.get();
                container.start();
            } catch (RuntimeException e) {
                if (container != null) {
                    try {
                        container.close();
                    } catch (RuntimeException ignored) {
                        // The container may never have started; nothing to clean up
                    }
                }
                String reason = describeStartFailure(e);
                log.error("Sandbox container failed to start: {}", reason, e);
                throw new ApiException(HttpStatus.INTERNAL_SERVER_ERROR, "INTERNAL_ERROR",
                        "Could not start the PostgreSQL container: " + reason, e);
            }

            Instant createdAt = Instant.now().truncatedTo(ChronoUnit.SECONDS);
            SandboxRecord record;
            synchronized (capacityLock) {
                String sandboxId = registry.nextSandboxId();
                record = new SandboxRecord(
                        sandboxId, request.name(), createdAt, container, SandboxStatus.CREATED);
                registry.add(record);
                inFlightCreations--;
                registered = true;
            }

            // Never log the password
            log.info("Sandbox {} started: containerId={}, host={}, port={}, jdbcUrl={}, sourceDatabase={}",
                    record.getSandboxId(), container.getContainerId(), container.getHost(),
                    container.getMappedPort(POSTGRES_INTERNAL_PORT), container.getJdbcUrl(),
                    request.sourceDatabase());

            return toResponse(record);
        } finally {
            if (!registered) {
                synchronized (capacityLock) {
                    inFlightCreations--;
                }
            }
        }
    }

    /** Returns the public details of one sandbox, or 404 if it does not exist. */
    public SandboxResponse getSandbox(String sandboxId) {
        return toResponse(getRecord(sandboxId));
    }

    /** Returns the replay metrics of one sandbox (all zeros until a replay has run). */
    public MetricsResponse getMetrics(String sandboxId) {
        return getRecord(sandboxId).getTelemetry().toMetrics(sandboxId);
    }

    /** Returns the newest SQL errors of one sandbox. The contract's default limit is 50. */
    public SqlErrorsResponse getErrors(String sandboxId, int limit) {
        SandboxRecord record = getRecord(sandboxId);
        validateLimit(limit);
        return new SqlErrorsResponse(sandboxId, record.getTelemetry().latestErrors(limit));
    }

    /** Returns the newest CDC parser warnings of one sandbox. */
    public ParserWarningsResponse getWarnings(String sandboxId, int limit) {
        SandboxRecord record = getRecord(sandboxId);
        validateLimit(limit);
        return new ParserWarningsResponse(sandboxId, record.getTelemetry().latestWarnings(limit));
    }

    /** Returns aggregate replay statistics for one sandbox. */
    public ReplayStatsResponse getStats(String sandboxId) {
        SandboxRecord record = getRecord(sandboxId);
        return record.getTelemetry().toStats(sandboxId, record.getStatus());
    }

    private static void validateLimit(int limit) {
        if (limit < 1 || limit > 500) {
            throw new ApiException(HttpStatus.BAD_REQUEST, "VALIDATION_ERROR",
                    "limit must be between 1 and 500");
        }
    }

    /** Opens a live event stream (Server-Sent Events) for one sandbox. */
    public SseEmitter openEventStream(String sandboxId) {
        SandboxRecord record = getRecord(sandboxId);

        // Same lock as seed, migration, replay and delete
        synchronized (record) {
            // A delete may have finished while we waited for the lock
            if (registry.find(sandboxId).isEmpty()) {
                throw sandboxNotFound(sandboxId);
            }
            return events.subscribe(record);
        }
    }

    /** Creates the sample tables and rows inside the sandbox's database. */
    public SeedResponse seedSandbox(String sandboxId, SeedRequest request) {
        SandboxRecord record = getRecord(sandboxId);

        // Claim the sandbox: only one seed can run at a time for the same sandbox
        synchronized (record) {
            if (registry.find(sandboxId).isEmpty()) {
                throw sandboxNotFound(sandboxId);
            }
            boolean busy = record.getStatus() == SandboxStatus.SEEDING
                    || record.getStatus() == SandboxStatus.REPLAYING;
            if (busy || !record.getContainer().isRunning()) {
                throw new ApiException(HttpStatus.CONFLICT, "SANDBOX_NOT_READY",
                        "Sandbox is not ready to be seeded");
            }
            record.setStatus(SandboxStatus.SEEDING);
        }

        try {
            Map<String, Integer> rowCounts = seeder.seed(record.getContainer());
            synchronized (record) {
                record.setStatus(SandboxStatus.SEEDED);
            }
            log.info("Sandbox {} seeded (mode={}): {}", sandboxId, request.mode(), rowCounts);
            return new SeedResponse(sandboxId, SandboxStatus.SEEDED, rowCounts);
        } catch (SQLException | RuntimeException e) {
            synchronized (record) {
                record.setStatus(SandboxStatus.FAILED);
            }
            throw new ApiException(HttpStatus.INTERNAL_SERVER_ERROR, "INTERNAL_ERROR",
                    "Could not seed the database", e);
        }
    }

    /**
     * Runs a migration script on the sandbox's database.
     * The script is applied as one transaction: all of it or nothing.
     */
    public MigrationResponse applyMigration(String sandboxId, MigrationRequest request) {
        SandboxRecord record = getRecord(sandboxId);

        // Same lock as seed and delete, so they cannot run at the same moment
        synchronized (record) {
            // A delete may have finished while we waited for the lock
            if (registry.find(sandboxId).isEmpty()) {
                throw sandboxNotFound(sandboxId);
            }
            if (record.getStatus() == SandboxStatus.SEEDING
                    || record.getStatus() == SandboxStatus.FAILED
                    || !record.getContainer().isRunning()) {
                throw new ApiException(HttpStatus.CONFLICT, "SANDBOX_NOT_READY",
                        "Sandbox is not ready for a migration");
            }

            // Advisory analysis uses this sandbox's observed simulator SQL history. PostgreSQL
            // remains authoritative and decides whether the migration itself is valid.
            var warnings = migrationImpactAnalyzer.analyze(request.script(), record.getTelemetry());

            try {
                migrator.apply(record.getContainer(), request.script());
            } catch (SQLException e) {
                log.warn("Migration failed on sandbox {}: SQLState={}", sandboxId, e.getSQLState());
                throw new ApiException(HttpStatus.valueOf(422), "MIGRATION_FAILED",
                        "Migration failed: " + firstLine(e.getMessage()), e);
            }

            String migrationId = registry.nextMigrationId();
            Instant appliedAt = Instant.now().truncatedTo(ChronoUnit.SECONDS);
            log.info("Migration {} applied on sandbox {}", migrationId, sandboxId);
            return new MigrationResponse(migrationId, sandboxId, "APPLIED", appliedAt, warnings);
        }
    }

    /** Starts or stops the replay of one sandbox with the replay engine chosen by sandbox.replay.mode. */
    public ReplayResponse controlReplay(String sandboxId, ReplayRequest request) {
        SandboxRecord record = getRecord(sandboxId);

        // Same lock as seed, migration and delete
        synchronized (record) {
            // A delete may have finished while we waited for the lock
            if (registry.find(sandboxId).isEmpty()) {
                throw sandboxNotFound(sandboxId);
            }

            if (request.action() == ReplayAction.START) {
                return startReplay(record);
            }
            return stopReplay(record);
        }
    }

    private ReplayResponse startReplay(SandboxRecord record) {
        SandboxStatus status = record.getStatus();

        // Already running: starting again changes nothing
        if (status == SandboxStatus.REPLAYING) {
            return new ReplayResponse(record.getSandboxId(), ReplayStatus.RUNNING);
        }

        // Replay needs the sample tables, so the sandbox must have been seeded
        boolean seeded = status == SandboxStatus.SEEDED || status == SandboxStatus.STOPPED;
        if (!seeded || !record.getContainer().isRunning()) {
            throw new ApiException(HttpStatus.CONFLICT, "SANDBOX_NOT_READY",
                    "Sandbox must be seeded before a replay can start");
        }

        // Set REPLAYING before launching background threads so immediate failures
        // can atomically transition REPLAYING -> FAILED without racing.
        record.setStatus(SandboxStatus.REPLAYING);
        record.getTelemetry().markReplayStarted();
        try {
            replayer.start(record);
        } catch (RuntimeException e) {
            record.setStatus(status);
            throw e;
        }
        log.info("Replay started on sandbox {}", record.getSandboxId());
        return new ReplayResponse(record.getSandboxId(), ReplayStatus.RUNNING);
    }

    private ReplayResponse stopReplay(SandboxRecord record) {
        replayer.stop(record.getSandboxId());
        record.getTelemetry().markReplayStopped();

        // Only a sandbox that was really replaying becomes STOPPED
        if (record.compareAndSetStatus(SandboxStatus.REPLAYING, SandboxStatus.STOPPED)) {
            log.info("Replay stopped on sandbox {}", record.getSandboxId());
        }
        return new ReplayResponse(record.getSandboxId(), ReplayStatus.STOPPED);
    }

    /** Finds the internal record, or throws the contract's SANDBOX_NOT_FOUND. */
    public SandboxRecord getRecord(String sandboxId) {
        return registry.find(sandboxId).orElseThrow(() -> sandboxNotFound(sandboxId));
    }

    /**
     * Stops and removes the container, then forgets the sandbox.
     * The registry entry is removed ONLY after the container stopped successfully,
     * so a failed stop never leaves a running container that the app has forgotten.
     */
    public void deleteSandbox(String sandboxId) {
        SandboxRecord record = getRecord(sandboxId);

        // Same lock that seedSandbox uses to claim the sandbox
        synchronized (record) {
            // Another delete may have finished while we waited for the lock
            if (registry.find(sandboxId).isEmpty()) {
                throw sandboxNotFound(sandboxId);
            }

            if (record.getStatus() == SandboxStatus.SEEDING) {
                throw new ApiException(HttpStatus.CONFLICT, "SANDBOX_NOT_READY",
                        "Sandbox is being seeded and cannot be deleted right now");
            }

            // A running replay must stop before its container disappears
            if (record.getStatus() == SandboxStatus.REPLAYING || replayer.isRunning(sandboxId)) {
                replayer.stop(sandboxId);
                record.getTelemetry().markReplayStopped();
                record.compareAndSetStatus(SandboxStatus.REPLAYING, SandboxStatus.STOPPED);
            }

            try {
                // 1) Stop and remove the container first
                record.getContainer().stop();
            } catch (RuntimeException e) {
                // The registry entry stays, so the delete can be retried
                log.error("Could not stop the container of sandbox {}", sandboxId, e);
                throw new ApiException(HttpStatus.INTERNAL_SERVER_ERROR, "INTERNAL_ERROR",
                        "Could not stop the PostgreSQL container", e);
            }

            // 2) Only now forget the sandbox, end its live streams, and clean up replay resources
            registry.remove(sandboxId);
            events.closeAll(sandboxId);
            replayer.cleanup(record);
            log.info("Sandbox {} deleted, container stopped and removed", sandboxId);
        }
    }

    /** Stops active replays, SSE streams, and sandbox containers on graceful shutdown. */
    @Override
    public void destroy() {
        for (SandboxRecord record : registry.findAll()) {
            String sandboxId = record.getSandboxId();
            try {
                replayer.stop(sandboxId);
                record.getTelemetry().markReplayStopped();
            } catch (RuntimeException e) {
                log.warn("Failed to stop replay for sandbox {} during shutdown: {}", sandboxId, e.getMessage());
            }
            if (record.getContainer() != null) {
                stopQuietly(record.getContainer());
            }
            registry.remove(sandboxId);
            events.closeAll(sandboxId);
            replayer.cleanup(record);
        }
    }

    private ApiException sandboxNotFound(String sandboxId) {
        log.warn("Sandbox {} not found", sandboxId);
        return new ApiException(HttpStatus.NOT_FOUND, "SANDBOX_NOT_FOUND", "Sandbox not found");
    }

    private void stopQuietly(PostgreSQLContainer container) {
        try {
            container.close();
        } catch (RuntimeException ignored) {
            // The container may never have started; nothing to clean up
        }
    }

    // Turns a Testcontainers failure into a short, safe hint (no stack trace, no internals)
    private String describeStartFailure(Throwable error) {
        // The useful text is often in a nested cause, so read the whole chain
        StringBuilder all = new StringBuilder();
        Throwable t = error;
        for (int i = 0; t != null && i < 10; i++, t = t.getCause()) {
            all.append(t.getClass().getSimpleName()).append(' ')
               .append(t.getMessage()).append(' ');
        }
        String text = all.toString().toLowerCase();

        if (text.contains("could not find a valid docker environment")) {
            return "Docker is not reachable from the backend. Start Docker Desktop and check DOCKER_HOST.";
        }
        if (text.contains("pull") || text.contains("containerfetchexception")
                || text.contains("toomanyrequests") || text.contains("manifest")) {
            return "an image could not be pulled. Check internet access and Docker Hub limits.";
        }
        if (text.contains("timed out") || text.contains("timeout")) {
            return "PostgreSQL did not become ready in time. Check Docker's CPU and memory, then try again.";
        }
        if (text.contains("port is already allocated") || text.contains("address already in use")) {
            return "a required port is already in use.";
        }
        return "see the backend log for the full error.";
    }

    // PostgreSQL error texts can span several lines: keep only the first one
    private String firstLine(String text) {
        if (text == null) {
            return "unknown error";
        }
        int newline = text.indexOf('\n');
        return (newline >= 0 ? text.substring(0, newline) : text).trim();
    }

    private SandboxResponse toResponse(SandboxRecord record) {
        return new SandboxResponse(record.getSandboxId(), record.getName(),
                record.getStatus(), record.getCreatedAt());
    }
}
