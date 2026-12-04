package com.internship.testcontainers_postgres_manager.service;

import java.time.Instant;

import org.testcontainers.postgresql.PostgreSQLContainer;

import com.internship.testcontainers_postgres_manager.dto.SandboxStatus;

import java.util.UUID;

/**
 * Internal object (never sent to the client) that bundles everything we know
 * about one sandbox: its public details, the live Docker container and its scoreboard.
 */
public class SandboxRecord {
    // Kafka consumer group of this sandbox. Sandbox ids restart at sbx-001 after every backend
    // restart, so the random part stops a new sandbox from resuming an old sandbox's offsets.
    private final String replayGroupId;
    private final String sandboxId;
    private final String name;
    private final Instant createdAt;
    private final PostgreSQLContainer container;

    // Replay counters and SQL errors of this sandbox
    private final SandboxTelemetry telemetry = new SandboxTelemetry();

    // volatile: a change made by one request thread is immediately visible to the others
    private volatile SandboxStatus status;

    public SandboxRecord(String sandboxId, String name, Instant createdAt,
                         PostgreSQLContainer container, SandboxStatus status) {
        this.sandboxId = sandboxId;
        this.name = name;
        this.createdAt = createdAt;
        this.container = container;
        this.status = status;
        this.replayGroupId = "sandbox-" + sandboxId + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    public String getSandboxId() { return sandboxId; }
    public String getName() { return name; }
    public Instant getCreatedAt() { return createdAt; }
    public PostgreSQLContainer getContainer() { return container; }
    public SandboxTelemetry getTelemetry() { return telemetry; }
    public SandboxStatus getStatus() { return status; }
    public void setStatus(SandboxStatus status) { this.status = status; }
     public String getReplayGroupId() { return replayGroupId; }
}
