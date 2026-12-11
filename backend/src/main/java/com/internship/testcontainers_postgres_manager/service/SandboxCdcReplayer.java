package com.internship.testcontainers_postgres_manager.service;

import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.testcontainers.postgresql.PostgreSQLContainer;

import com.internship.testcontainers_postgres_manager.dto.SandboxStatus;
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

    private record Running(KafkaReplayLoop loop, Thread thread) {
    }

    private final Map<String, Running> running = new ConcurrentHashMap<>();
    private final String bootstrapServers;
    private final int fkMaxAttempts;
    private final long fkRetryDelayMs;

    public SandboxCdcReplayer(
            @Value("${sandbox.replay.kafka.bootstrap-servers:localhost:9092}") String bootstrapServers,
            @Value("${sandbox.replay.fk-max-attempts:10}") int fkMaxAttempts,
            @Value("${sandbox.replay.fk-retry-delay-ms:1000}") long fkRetryDelayMs) {
        this.bootstrapServers = bootstrapServers;
        this.fkMaxAttempts = fkMaxAttempts;
        this.fkRetryDelayMs = fkRetryDelayMs;
    }

    public boolean isRunning(String sandboxId) {
        return running.containsKey(sandboxId);
    }

    /** Starts the replay of a sandbox. Does nothing if it is already running. */
    public synchronized void start(SandboxRecord record) {
        String sandboxId = record.getSandboxId();
        if (running.containsKey(sandboxId)) {
            return;
        }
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
        running.put(sandboxId, new Running(loop, thread));
        thread.start();
        log.info("CDC replay started for sandbox {} with group {}", sandboxId, record.getReplayGroupId());
    }

    /** Stops the replay of a sandbox. Does nothing if it is not running. */
    public synchronized void stop(String sandboxId) {
        Running current = running.remove(sandboxId);
        if (current == null) {
            return;
        }
        current.loop().stop();
        try {
            current.thread().join(5000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        log.info("CDC replay stopped for sandbox {}", sandboxId);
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
            if (record.getStatus() == SandboxStatus.REPLAYING) {
                record.setStatus(SandboxStatus.FAILED);
            }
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
