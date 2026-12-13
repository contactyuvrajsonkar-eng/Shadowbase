package com.internship.testcontainers_postgres_manager.dto;

import java.time.Instant;

/**
 * JSON returned by GET /api/v1/sandboxes/{sandboxId}/stats.
 */
public record ReplayStatsResponse(
        String sandboxId,
        SandboxStatus status,
        long totalProcessed,
        long appliedCount,
        long failedCount,
        long warnedCount,
        long ignoredCount,
        int waitingCount,
        double errorRatePercent,
        long lagMs,
        Instant startedAt,
        Instant updatedAt
) {
}
