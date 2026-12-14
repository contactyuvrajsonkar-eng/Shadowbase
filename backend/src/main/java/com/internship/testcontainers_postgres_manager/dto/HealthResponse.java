package com.internship.testcontainers_postgres_manager.dto;

import java.time.Instant;

/**
 * JSON returned by GET /api/v1/health.
 */
public record HealthResponse(
        String status,
        boolean dockerAvailable,
        String replayMode,
        int activeSandboxes,
        int maxSandboxes,
        Instant timestamp
) {
}
