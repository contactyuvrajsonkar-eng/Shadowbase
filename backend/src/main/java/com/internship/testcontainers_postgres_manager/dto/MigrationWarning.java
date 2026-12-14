package com.internship.testcontainers_postgres_manager.dto;

/** A non-blocking warning returned after a migration has been applied. */
public record MigrationWarning(
        String code,
        String tableName,
        String columnName,
        long observedUses,
        long threshold,
        String message
) {
}
