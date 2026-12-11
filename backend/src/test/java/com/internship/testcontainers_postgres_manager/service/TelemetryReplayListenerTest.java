package com.internship.testcontainers_postgres_manager.service;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

import com.shadowbase.cdc.replay.AppliedEvent;
import com.shadowbase.cdc.replay.CdcRecord;
import com.shadowbase.cdc.replay.ReplayFailure;

/** Plain unit test: no Docker and no Kafka. */
class TelemetryReplayListenerTest {

    private static final CdcRecord RECORD = new CdcRecord("shadowbase.public.orders", 0, 7, "{\"id\":3}", "{}");

    @Test
    void appliedEvents_countAsReplayedQueries_andFailuresBecomeSqlErrors() {
        SandboxTelemetry telemetry = new SandboxTelemetry();
        TelemetryReplayListener listener = new TelemetryReplayListener(telemetry);

        listener.applied(new AppliedEvent(RECORD, "orders", "c", 3, 40));
        listener.applied(new AppliedEvent(RECORD, "orders", "d", 2, 25));
        listener.failed(new ReplayFailure(RECORD, "orders", "u", ReplayFailure.Reason.SQL_ERROR,
                "42703", "column \"status\" of relation \"orders\" does not exist", 1));

        assertEquals(3L, telemetry.toMetrics("sbx-001").queriesReplayed());
        assertEquals(1L, telemetry.toMetrics("sbx-001").errorCount());
        assertEquals("UPDATE", telemetry.latestErrors(1).get(0).operation());
        assertEquals("orders", telemetry.latestErrors(1).get(0).tableName());
        assertEquals("42703", telemetry.latestErrors(1).get(0).sqlState());
    }

    @Test
    void failureWithoutSqlState_isStoredAsUnknown_andExhaustedForeignKeyExplainsTheTries() {
        SandboxTelemetry telemetry = new SandboxTelemetry();
        TelemetryReplayListener listener = new TelemetryReplayListener(telemetry);

        listener.failed(new ReplayFailure(RECORD, "orders", "?", ReplayFailure.Reason.DECODE, null, "Not valid JSON", 0));
        listener.failed(new ReplayFailure(RECORD, "orders", "c", ReplayFailure.Reason.FK_RETRIES_EXHAUSTED,
                "23503", "violates foreign key constraint", 10));

        assertEquals("Foreign key still failing after 10 tries: violates foreign key constraint",
                telemetry.latestErrors(2).get(0).message());                 // newest first
        assertEquals("unknown", telemetry.latestErrors(2).get(1).sqlState());
        assertEquals("UNKNOWN", telemetry.latestErrors(2).get(1).operation());
    }
}
