package com.internship.testcontainers_postgres_manager.dto;

import java.time.Instant;

/**
 * One parser/mapping warning emitted while reading a CDC event before SQL execution.
 */
public record ParserWarningItem(
        String warningId,
        String code,
        String tableName,
        String topic,
        Integer partition,
        Long offset,
        String message,
        Instant occurredAt
) {
}
