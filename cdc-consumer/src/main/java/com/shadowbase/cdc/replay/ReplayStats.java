package com.shadowbase.cdc.replay;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * Thread-safe replay statistics for a CDC stream replayer.
 *
 * <p>{@code totalProcessed} counts records that reached a terminal outcome in replay
 * ({@code appliedCount + failedCount + ignoredCount}). Decode problems emit both a
 * {@link ReplayFailure} and a {@link ParserWarning}, so {@code warnedCount} is tracked
 * separately without double-counting {@code totalProcessed}.
 */
public final class ReplayStats {

    public enum Status {
        IDLE,
        RUNNING,
        STOPPED,
        FAILED
    }

    public record Snapshot(
            long totalProcessed,
            long appliedCount,
            long failedCount,
            long warnedCount,
            long ignoredCount,
            int waitingCount,
            Status status,
            Instant startedAt,
            Instant updatedAt
    ) {
    }

    private final Supplier<Instant> clock;
    private long appliedCount;
    private long failedCount;
    private long warnedCount;
    private long ignoredCount;
    private int waitingCount;
    private Status status = Status.IDLE;
    private Instant startedAt;
    private Instant updatedAt;

    public ReplayStats() {
        this(() -> Instant.now().truncatedTo(ChronoUnit.SECONDS));
    }

    public ReplayStats(Supplier<Instant> clock) {
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.updatedAt = now();
    }

    public synchronized void markRunning() {
        Instant timestamp = now();
        if (startedAt == null) {
            startedAt = timestamp;
        }
        status = Status.RUNNING;
        updatedAt = timestamp;
    }

    public synchronized void markStopped() {
        status = Status.STOPPED;
        updatedAt = now();
    }

    public synchronized void markFailed() {
        status = Status.FAILED;
        updatedAt = now();
    }

    public synchronized void recordApplied() {
        appliedCount++;
        updatedAt = now();
    }

    public synchronized void recordFailed() {
        failedCount++;
        updatedAt = now();
    }

    public synchronized void recordWarned() {
        warnedCount++;
        updatedAt = now();
    }

    public synchronized void recordIgnored(int count) {
        if (count < 0) {
            throw new IllegalArgumentException("count must not be negative");
        }
        if (count == 0) {
            return;
        }
        ignoredCount += count;
        updatedAt = now();
    }

    public synchronized void setWaiting(int waitingCount) {
        if (waitingCount < 0) {
            throw new IllegalArgumentException("waitingCount must not be negative");
        }
        this.waitingCount = waitingCount;
        this.updatedAt = now();
    }

    /** Records outcomes from a completed batch in one atomic update. */
    public synchronized void recordBatch(BatchResult result) {
        Objects.requireNonNull(result, "result must not be null");
        appliedCount += result.applied().size();
        failedCount += result.failures().size();
        warnedCount += result.warnings().size();
        ignoredCount += result.ignored();
        waitingCount = result.waiting();
        updatedAt = now();
    }

    public synchronized long totalProcessed() {
        return appliedCount + failedCount + ignoredCount;
    }

    public synchronized long appliedCount() {
        return appliedCount;
    }

    public synchronized long failedCount() {
        return failedCount;
    }

    public synchronized long warnedCount() {
        return warnedCount;
    }

    public synchronized long ignoredCount() {
        return ignoredCount;
    }

    public synchronized int waitingCount() {
        return waitingCount;
    }

    public synchronized Status status() {
        return status;
    }

    public synchronized Instant startedAt() {
        return startedAt;
    }

    public synchronized Instant updatedAt() {
        return updatedAt;
    }

    public synchronized Snapshot snapshot() {
        return new Snapshot(
                totalProcessed(),
                appliedCount,
                failedCount,
                warnedCount,
                ignoredCount,
                waitingCount,
                status,
                startedAt,
                updatedAt);
    }

    private Instant now() {
        return clock.get().truncatedTo(ChronoUnit.SECONDS);
    }
}
