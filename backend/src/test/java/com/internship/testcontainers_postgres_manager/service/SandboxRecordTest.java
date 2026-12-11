package com.internship.testcontainers_postgres_manager.service;

import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;

import org.junit.jupiter.api.Test;

import com.internship.testcontainers_postgres_manager.dto.SandboxStatus;

/** Plain unit test: the record does not touch Docker, so the container can be null here. */
class SandboxRecordTest {

    @Test
    void replayGroupId_isUniquePerSandboxInstance_evenWithTheSameSandboxId() {
        SandboxRecord first = new SandboxRecord("sbx-001", "demo", Instant.now(), null, SandboxStatus.CREATED);
        SandboxRecord second = new SandboxRecord("sbx-001", "demo", Instant.now(), null, SandboxStatus.CREATED);

        assertTrue(first.getReplayGroupId().startsWith("sandbox-sbx-001-"));
        assertNotEquals(first.getReplayGroupId(), second.getReplayGroupId());
    }
}
