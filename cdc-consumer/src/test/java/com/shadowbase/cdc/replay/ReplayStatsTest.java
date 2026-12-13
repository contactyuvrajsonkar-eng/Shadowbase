package com.shadowbase.cdc.replay;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

class ReplayStatsTest {

    @Test
    void initialStats_areIdleAndZero() {
        Instant t0 = Instant.parse("2026-12-01T10:00:00Z");
        ReplayStats stats = new ReplayStats(() -> t0);

        ReplayStats.Snapshot snapshot = stats.snapshot();
        assertEquals(0L, snapshot.totalProcessed());
        assertEquals(0L, snapshot.appliedCount());
        assertEquals(0L, snapshot.failedCount());
        assertEquals(0L, snapshot.warnedCount());
        assertEquals(0L, snapshot.ignoredCount());
        assertEquals(0, snapshot.waitingCount());
        assertEquals(ReplayStats.Status.IDLE, snapshot.status());
        assertNull(snapshot.startedAt());
        assertEquals(t0, snapshot.updatedAt());
    }

    @Test
    void lifecycleAndCounters_trackAppliedFailedWarnedIgnoredAndWaiting() {
        AtomicReference<Instant> clock = new AtomicReference<>(Instant.parse("2026-12-01T10:00:00.750Z"));
        ReplayStats stats = new ReplayStats(clock::get);

        stats.markRunning();
        clock.set(Instant.parse("2026-12-01T10:00:05Z"));
        stats.recordApplied();
        stats.recordApplied();
        stats.recordFailed();
        stats.recordWarned();
        stats.recordIgnored(3);
        stats.setWaiting(2);

        ReplayStats.Snapshot running = stats.snapshot();
        assertEquals(ReplayStats.Status.RUNNING, running.status());
        assertEquals(Instant.parse("2026-12-01T10:00:00Z"), running.startedAt());
        assertEquals(Instant.parse("2026-12-01T10:00:05Z"), running.updatedAt());
        assertEquals(6L, running.totalProcessed());
        assertEquals(2L, running.appliedCount());
        assertEquals(1L, running.failedCount());
        assertEquals(1L, running.warnedCount());
        assertEquals(3L, running.ignoredCount());
        assertEquals(2, running.waitingCount());

        clock.set(Instant.parse("2026-12-01T10:00:10Z"));
        stats.markStopped();
        assertEquals(ReplayStats.Status.STOPPED, stats.status());
        assertEquals(Instant.parse("2026-12-01T10:00:10Z"), stats.updatedAt());

        stats.markFailed();
        assertEquals(ReplayStats.Status.FAILED, stats.status());
    }

    @Test
    void recordBatch_updatesAllCountersWithoutDoubleCountingWarnings() {
        ReplayStats stats = new ReplayStats();
        CdcRecord rec = new CdcRecord("shadowbase.public.orders", 0, 1L, "{}", "{}");
        AppliedEvent applied = new AppliedEvent(rec, "orders", "c", 2L, 10L);
        ReplayFailure failure = new ReplayFailure(rec, "orders", "?", ReplayFailure.Reason.DECODE, null, "bad", 0);
        ParserWarning warning = ParserWarning.from(rec, "orders", "Not valid JSON");

        stats.recordBatch(new BatchResult(List.of(applied), List.of(failure), List.of(warning), 2, 1, Map.of()));

        assertEquals(1L, stats.appliedCount());
        assertEquals(1L, stats.failedCount());
        assertEquals(1L, stats.warnedCount());
        assertEquals(2L, stats.ignoredCount());
        assertEquals(1, stats.waitingCount());
        assertEquals(4L, stats.totalProcessed());
    }

    @Test
    void negativeCounts_areRejected() {
        ReplayStats stats = new ReplayStats();
        assertThrows(IllegalArgumentException.class, () -> stats.recordIgnored(-1));
        assertThrows(IllegalArgumentException.class, () -> stats.setWaiting(-1));
    }
}
