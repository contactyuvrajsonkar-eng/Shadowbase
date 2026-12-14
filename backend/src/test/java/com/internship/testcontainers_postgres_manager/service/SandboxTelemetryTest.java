package com.internship.testcontainers_postgres_manager.service;
import java.util.ArrayList;
import java.util.function.Consumer;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;

import org.junit.jupiter.api.Test;

import com.internship.testcontainers_postgres_manager.dto.MetricsResponse;
import com.internship.testcontainers_postgres_manager.dto.ParserWarningItem;
import com.internship.testcontainers_postgres_manager.dto.ReplayStatsResponse;
import com.internship.testcontainers_postgres_manager.dto.SandboxStatus;
import com.internship.testcontainers_postgres_manager.dto.SqlErrorItem;
import com.shadowbase.cdc.replay.CdcRecord;
import com.shadowbase.cdc.replay.ParserWarning;

/** Plain unit test: no Docker and no Spring needed. */
class SandboxTelemetryTest {

	@Test
	void newTelemetry_isAllZero() {
		MetricsResponse m = new SandboxTelemetry().toMetrics("sbx-001");

		assertEquals(0, m.queriesReplayed());
		assertEquals(0, m.errorCount());
		assertEquals(0.0, m.errorRatePercent(), 0.001);
	}

	@Test
	void errorRate_matchesTheContractExample() {
		SandboxTelemetry telemetry = new SandboxTelemetry();
		for (int i = 0; i < 22; i++) {
			telemetry.recordSuccess(140);
		}
		telemetry.recordError("UPDATE", "orders", "Column status does not exist", "42703", 140);
		telemetry.recordError("UPDATE", "orders", "Column status does not exist", "42703", 140);

		MetricsResponse m = telemetry.toMetrics("sbx-001");

		assertEquals(24, m.queriesReplayed());
		assertEquals(2, m.errorCount());
		assertEquals(8.33, m.errorRatePercent(), 0.001);
		assertEquals(140, m.lagMs());
	}

	@Test
	void latestErrors_areNewestFirstAndRespectTheLimit() {
		SandboxTelemetry telemetry = new SandboxTelemetry();
		telemetry.recordError("INSERT", "orders", "first", "42703", 10);
		telemetry.recordError("UPDATE", "orders", "second", "42703", 10);
		telemetry.recordError("DELETE", "orders", "third", "42703", 10);

		List<SqlErrorItem> items = telemetry.latestErrors(2);

		assertEquals(2, items.size());
		assertEquals("evt-003", items.get(0).eventId());
		assertEquals("evt-002", items.get(1).eventId());
		assertTrue(telemetry.latestErrors(50).size() == 3);
	}
    @Test
    void errorListener_receivesEveryRecordedError_untilRemoved() {
        SandboxTelemetry telemetry = new SandboxTelemetry();
        List<SqlErrorItem> received = new ArrayList<>();
        Consumer<SqlErrorItem> listener = received::add;

        telemetry.addErrorListener(listener);
        telemetry.recordError("UPDATE", "orders", "boom", "42703", 5);
        telemetry.removeErrorListener(listener);
        telemetry.recordError("UPDATE", "orders", "boom", "42703", 5);

        assertEquals(1, received.size());
        assertEquals("evt-001", received.get(0).eventId());
    }

    @Test
    void columnUsageCountsAreSandboxLocalAndCaseInsensitiveForUnquotedNames() {
        SandboxTelemetry telemetry = new SandboxTelemetry();
        telemetry.recordColumnUsage("orders", "status");
        telemetry.recordColumnUsage("orders", "status");
        telemetry.recordColumnUsage("customers", "status");

        assertEquals(2, telemetry.columnUsageCount("ORDERS", "status"));
        assertEquals(1, telemetry.columnUsageCount("customers", "status"));
        assertEquals(0, telemetry.columnUsageCount("orders", "email"));
    }

    @Test
    void warnings_areStoredNewestFirstRespectLimitAndNotifyListeners() {
        SandboxTelemetry telemetry = new SandboxTelemetry();
        List<ParserWarningItem> received = new ArrayList<>();
        Consumer<ParserWarningItem> listener = received::add;
        telemetry.addWarningListener(listener);

        CdcRecord rec1 = new CdcRecord("shadowbase.public.orders", 0, 1L, "{}", "{}");
        CdcRecord rec2 = new CdcRecord("shadowbase.public.orders", 0, 2L, "{}", "{}");
        telemetry.recordWarning(ParserWarning.from(rec1, "orders", "Not valid JSON"));
        telemetry.recordWarning(ParserWarning.from(rec2, "orders", "Unsupported Debezium operation: t"));
        telemetry.removeWarningListener(listener);
        telemetry.recordWarning(ParserWarning.from(null, "orders", "Kafka key id does not match"));

        List<ParserWarningItem> latest = telemetry.latestWarnings(2);
        assertEquals(2, latest.size());
        assertEquals("wrn-003", latest.get(0).warningId());
        assertEquals("KEY_ID_MISMATCH", latest.get(0).code());
        assertEquals("wrn-002", latest.get(1).warningId());
        assertEquals("UNSUPPORTED_OPERATION", latest.get(1).code());
        assertEquals(2L, latest.get(1).offset());
        assertEquals(2, received.size());
    }

    @Test
    void toStats_reportsLifecycleCountsAndErrorRate() {
        SandboxTelemetry telemetry = new SandboxTelemetry();
        telemetry.markReplayStarted();
        telemetry.recordSuccess(50);
        telemetry.recordSuccess(100);
        telemetry.recordError("UPDATE", "orders", "missing column", "42703", 120);
        telemetry.recordWarning(ParserWarning.from(null, "orders", "Not valid JSON"));
        telemetry.recordBatchProgress(3, 2);

        ReplayStatsResponse stats = telemetry.toStats("sbx-001", SandboxStatus.REPLAYING);
        assertEquals("sbx-001", stats.sandboxId());
        assertEquals(SandboxStatus.REPLAYING, stats.status());
        assertEquals(6L, stats.totalProcessed());
        assertEquals(2L, stats.appliedCount());
        assertEquals(1L, stats.failedCount());
        assertEquals(1L, stats.warnedCount());
        assertEquals(3L, stats.ignoredCount());
        assertEquals(2, stats.waitingCount());
        assertEquals(33.33, stats.errorRatePercent(), 0.001);
        assertEquals(120L, stats.lagMs());
        assertTrue(stats.startedAt() != null);
    }

}