package com.internship.testcontainers_postgres_manager.dto;

import java.util.List;

/**
 * JSON returned by GET /api/v1/sandboxes/{sandboxId}/warnings.
 */
public record ParserWarningsResponse(String sandboxId, List<ParserWarningItem> items) {
}
