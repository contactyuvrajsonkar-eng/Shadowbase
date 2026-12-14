package com.internship.testcontainers_postgres_manager.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;

import org.junit.jupiter.api.Test;

import com.internship.testcontainers_postgres_manager.dto.MigrationWarning;

class MigrationImpactAnalyzerTest {

    private final MigrationImpactAnalyzer analyzer = new MigrationImpactAnalyzer();

    @Test
    void warnsWhenDropColumnReachesTheObservedUseThreshold() {
        SandboxTelemetry telemetry = telemetry("orders", "status", 5);

        List<MigrationWarning> warnings = analyzer.analyze(
                "ALTER TABLE public.orders DROP COLUMN status;", telemetry);

        assertEquals(1, warnings.size());
        MigrationWarning warning = warnings.get(0);
        assertEquals("HEAVILY_QUERIED_COLUMN_DROPPED", warning.code());
        assertEquals("orders", warning.tableName());
        assertEquals("status", warning.columnName());
        assertEquals(5, warning.observedUses());
        assertEquals(MigrationImpactAnalyzer.HEAVY_USE_THRESHOLD, warning.threshold());
    }

    @Test
    void ignoresLowUseColumnsAndNonDropAlterations() {
        SandboxTelemetry telemetry = telemetry("orders", "status", 4);

        assertTrue(analyzer.analyze("ALTER TABLE orders DROP COLUMN status;", telemetry).isEmpty());
        assertTrue(analyzer.analyze("ALTER TABLE orders ADD COLUMN note TEXT;", telemetry).isEmpty());
        assertTrue(analyzer.analyze("ALTER TABLE orders DROP CONSTRAINT orders_status_check;", telemetry).isEmpty());
    }

    @Test
    void warnsForEachDroppedColumnInOneAlterStatement() {
        SandboxTelemetry telemetry = telemetry("orders", "status", 5);
        for (int i = 0; i < 5; i++) {
            telemetry.recordColumnUsage("orders", "legacy_note");
        }

        List<MigrationWarning> warnings = analyzer.analyze(
                "ALTER TABLE public.orders DROP COLUMN status, DROP COLUMN legacy_note;", telemetry);

        assertEquals(2, warnings.size());
        assertEquals(List.of("status", "legacy_note"),
                warnings.stream().map(MigrationWarning::columnName).toList());
    }

    @Test
    void parserFailureIsReportedButDoesNotThrow() {
        List<MigrationWarning> warnings = analyzer.analyze("ALTER TABLE", new SandboxTelemetry());

        assertEquals(1, warnings.size());
        assertEquals("ANALYSIS_UNAVAILABLE", warnings.get(0).code());
    }

    private static SandboxTelemetry telemetry(String table, String column, int uses) {
        SandboxTelemetry telemetry = new SandboxTelemetry();
        for (int i = 0; i < uses; i++) {
            telemetry.recordColumnUsage(table, column);
        }
        return telemetry;
    }
}
