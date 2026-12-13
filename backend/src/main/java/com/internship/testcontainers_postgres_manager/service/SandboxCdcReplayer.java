package com.internship.testcontainers_postgres_manager.service;

import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.testcontainers.postgresql.PostgreSQLContainer;

import com.internship.testcontainers_postgres_manager.dto.SandboxStatus;
import com.internship.testcontainers_postgres_manager.exception.ApiException;
import com.shadowbase.cdc.replay.JacksonJsonReader;
import com.shadowbase.cdc.replay.JdbcPlanExecutor;
import com.shadowbase.cdc.replay.KafkaReplayLoop;
import com.shadowbase.cdc.replay.StreamReplayer;

/**
 * Real CDC replay: one Kafka consumer per replaying sandbox applies the Debezium events to the
 * sandbox's database. Used when sandbox.replay.mode=cdc.
 *
 * <p>Every sandbox has its own consumer group (SandboxRecord.getReplayGroupId), so every sandbox gets
 * the full event stream. Stopping and starting the replay of the same sandbox continues where it stopped.
 */
@Component
public class SandboxCdcReplayer implements DisposableBean, ReplayEngine {

    private static final Logger log = LoggerFactory.getLogger(SandboxCdcReplayer.class);
    private static final List<String> TOPICS = List.of("shadowbase.public.customers", "shadowbase.public.orders");

    @FunctionalInterface
    interface GroupDeleter {
        void deleteGroup(String bootstrapServers, String groupId) throws Exception;
    }

    private record Running(KafkaReplayLoop loop, Thread thread) {
    }

    private final Map<String, Running> running = new ConcurrentHashMap<>();
    private final String bootstrapServers;
    private final int fkMaxAttempts;
    private final long fkRetryDelayMs;
    private final GroupDeleter groupDeleter;

    @Autowired
    public SandboxCdcReplayer(
            @Value("${sandbox.replay.kafka.bootstrap-servers:localhost:9092}") String bootstrapServers,
            @Value("${sandbox.replay.fk-max-attempts:10}") int fkMaxAttempts,
            @Value("${sandbox.replay.fk-retry-delay-ms:1000}") long fkRetryDelayMs) {
        this(bootstrapServers, fkMaxAttempts, fkRetryDelayMs, SandboxCdcReplayer::deleteKafkaConsumerGroup);
    }

    SandboxCdcReplayer(String bootstrapServers, int fkMaxAttempts, long fkRetryDelayMs, GroupDeleter groupDeleter) {
        this.bootstrapServers = bootstrapServers;
        this.fkMaxAttempts = fkMaxAttempts;
        this.fkRetryDelayMs = fkRetryDelayMs;
        this.groupDeleter = groupDeleter;
    }

    @Override
    public boolean isRunning(String sandboxId) {
        return running.containsKey(sandboxId);
    }

    /** Starts the replay of a sandbox. Does nothing if it is already running. */
    @Override
    public void start(SandboxRecord record) {
        if (bootstrapServers == null || bootstrapServers.isBlank()) {
            throw new ApiException(HttpStatus.SERVICE_UNAVAILABLE, "REPLAY_UNAVAILABLE",
                    "Kafka bootstrap servers are not configured");
        }
        String sandboxId = record.getSandboxId();
        running.computeIfAbsent(sandboxId, id -> {
            PostgreSQLContainer container = record.getContainer();
            StreamReplayer replayer = new StreamReplayer(
                    new JacksonJsonReader(),
                    new JdbcPlanExecutor(),
                    () -> DriverManager.getConnection(
                            container.getJdbcUrl(), container.getUsername(), container.getPassword()),
                    new TelemetryReplayListener(record.getTelemetry()),
                    fkMaxAttempts, fkRetryDelayMs, System::currentTimeMillis);
            KafkaReplayLoop loop = new KafkaReplayLoop(
                    bootstrapServers, record.getReplayGroupId(), TOPICS, replayer, 0);

            Thread thread = new Thread(() -> runLoop(record, loop), "cdc-replay-" + sandboxId);
            thread.setDaemon(true);
            thread.start();
            log.info("CDC replay started for sandbox {} with group {}", sandboxId, record.getReplayGroupId());
            return new Running(loop, thread);
        });
    }

    /** Stops the replay of a sandbox. Does nothing if it is not running. */
    @Override
    public void stop(String sandboxId) {
        Running current = running.remove(sandboxId);
        if (current == null) {
            return;
        }
        current.loop().stop();
        try {
            current.thread().join(5000);
            if (current.thread().isAlive()) {
                log.warn("CDC replay thread for sandbox {} did not stop within 5s; interrupting", sandboxId);
                current.thread().interrupt();
                current.thread().join(1000);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        log.info("CDC replay stopped for sandbox {}", sandboxId);
    }

    /** Best-effort deletion of the sandbox's Kafka consumer group on sandbox deletion. */
    @Override
    public void cleanup(SandboxRecord record) {
        if (record == null) {
            return;
        }
        String groupId = record.getReplayGroupId();
        if (bootstrapServers == null || bootstrapServers.isBlank() || groupId == null || groupId.isBlank()) {
            return;
        }
        try {
            groupDeleter.deleteGroup(bootstrapServers, groupId);
            log.info("Deleted Kafka consumer group {} for sandbox {}", groupId, record.getSandboxId());
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            log.warn("Best-effort Kafka consumer group deletion failed for sandbox {} (group={}): {}",
                    record.getSandboxId(), groupId, firstLine(e.getMessage()));
        }
    }

    private static void deleteKafkaConsumerGroup(String bootstrapServers, String groupId) throws Exception {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 1500);
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 2000);
        props.put(AdminClientConfig.RETRIES_CONFIG, 0);
        try (Admin admin = Admin.create(props)) {
            admin.deleteConsumerGroups(List.of(groupId)).all().get(2, TimeUnit.SECONDS);
        }
    }

    private void runLoop(SandboxRecord record, KafkaReplayLoop loop) {
        try {
            loop.run();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException e) {
            log.error("CDC replay of sandbox {} stopped by an error", record.getSandboxId(), e);
            record.getTelemetry().recordError("REPLAY", "kafka",
                    "CDC replay stopped: " + firstLine(e.getMessage()), "XX000", 0);
            record.compareAndSetStatus(SandboxStatus.REPLAYING, SandboxStatus.FAILED);
        } finally {
            // forget this run, but not a newer run of the same sandbox
            running.computeIfPresent(record.getSandboxId(), (id, current) -> current.loop() == loop ? null : current);
        }
    }

    private static String firstLine(String text) {
        if (text == null) {
            return "unknown error";
        }
        int newline = text.indexOf('\n');
        return (newline >= 0 ? text.substring(0, newline) : text).trim();
    }

    @Override
    public void destroy() {
        new ArrayList<>(running.keySet()).forEach(this::stop);
    }
}
