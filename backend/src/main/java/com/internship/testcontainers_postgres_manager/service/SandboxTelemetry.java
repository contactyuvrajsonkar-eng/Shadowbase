package com.internship.testcontainers_postgres_manager.service;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

import com.internship.testcontainers_postgres_manager.dto.MetricsResponse;
import com.internship.testcontainers_postgres_manager.dto.ParserWarningItem;
import com.internship.testcontainers_postgres_manager.dto.ReplayStatsResponse;
import com.internship.testcontainers_postgres_manager.dto.SandboxStatus;
import com.internship.testcontainers_postgres_manager.dto.SqlErrorItem;
import com.shadowbase.cdc.replay.CdcRecord;
import com.shadowbase.cdc.replay.ParserWarning;

/**
 * Replay scoreboard of ONE sandbox: counters plus the latest SQL errors.
 * It lives inside the SandboxRecord, so it disappears together with the sandbox.
 * The data methods are synchronized because the replay thread writes while requests read.
 */
public class SandboxTelemetry {

    // Keep only the newest errors and warnings so memory cannot grow forever
    private static final int MAX_STORED_ERRORS = 500;
    private static final int MAX_STORED_WARNINGS = 500;

    private long queriesReplayed;
    private long errorCount;
    private long appliedCount;
    private long failedCount;
    private long warnedCount;
    private long ignoredCount;
    private int waitingCount;
    private long lagMs;
    private Instant startedAt;
    private Instant updatedAt = now();
    private int eventCounter;
    private int warningCounter;
    private final Deque<SqlErrorItem> errors = new ArrayDeque<>();
    private final Deque<ParserWarningItem> warnings = new ArrayDeque<>();
    private final Map<ColumnKey, Long> successfulColumnUses = new HashMap<>();

    private record ColumnKey(String table, String column) {
    }

    // Clients of the live stream that want to hear about every new error or warning
    private final List<Consumer<SqlErrorItem>> errorListeners = new CopyOnWriteArrayList<>();
    private final List<Consumer<ParserWarningItem>> warningListeners = new CopyOnWriteArrayList<>();

    /** A replayed query that worked. */
    public synchronized void recordSuccess(long lagMs) {
        queriesReplayed++;
        appliedCount++;
        touch(lagMs);
    }

    /** Records a column referenced by a successful simulator SQL statement. */
    public synchronized void recordColumnUsage(String tableName, String columnName) {
        if (tableName == null || tableName.isBlank() || columnName == null || columnName.isBlank()) {
            return;
        }
        ColumnKey key = new ColumnKey(normalizeIdentifier(tableName), normalizeIdentifier(columnName));
        successfulColumnUses.merge(key, 1L, Long::sum);
    }

    /** Number of successful simulator statements that referenced this table column. */
    public synchronized long columnUsageCount(String tableName, String columnName) {
        if (tableName == null || tableName.isBlank() || columnName == null || columnName.isBlank()) {
            return 0;
        }
        return successfulColumnUses.getOrDefault(
                new ColumnKey(normalizeIdentifier(tableName), normalizeIdentifier(columnName)), 0L);
    }

    /** A replayed query that failed. Returns the stored event. */
    public SqlErrorItem recordError(String operation, String tableName,
                                    String message, String sqlState, long lagMs) {
        SqlErrorItem item;

        synchronized (this) {
            // A failed query still counts as a replayed query: 2 errors out of 24 = 8.33%
            queriesReplayed++;
            errorCount++;
            failedCount++;
            eventCounter++;

            item = new SqlErrorItem(String.format("evt-%03d", eventCounter),
                    operation, tableName, message, sqlState, now());
            errors.addFirst(item); // newest first
            if (errors.size() > MAX_STORED_ERRORS) {
                errors.removeLast();
            }
            touch(lagMs);
        }

        // OUTSIDE the lock: a listener must never block the threads that use the scoreboard
        for (Consumer<SqlErrorItem> listener : errorListeners) {
            try {
                listener.accept(item);
            } catch (RuntimeException e) {
                // A broken listener must never break the replay
            }
        }
        return item;
    }

    public void addErrorListener(Consumer<SqlErrorItem> listener) {
        errorListeners.add(listener);
    }

    public void removeErrorListener(Consumer<SqlErrorItem> listener) {
        errorListeners.remove(listener);
    }

    /** A parser or mapping problem found while decoding a CDC event before SQL ran. */
    public ParserWarningItem recordWarning(ParserWarning warning) {
        if (warning == null) {
            return null;
        }
        ParserWarningItem item;
        synchronized (this) {
            warnedCount++;
            warningCounter++;
            CdcRecord rec = warning.record();
            item = new ParserWarningItem(
                    String.format("wrn-%03d", warningCounter),
                    warning.code().name(),
                    warning.table(),
                    rec == null ? null : rec.topic(),
                    rec == null ? null : rec.partition(),
                    rec == null ? null : rec.offset(),
                    warning.message(),
                    now());
            warnings.addFirst(item);
            if (warnings.size() > MAX_STORED_WARNINGS) {
                warnings.removeLast();
            }
            this.updatedAt = now();
        }

        for (Consumer<ParserWarningItem> listener : warningListeners) {
            try {
                listener.accept(item);
            } catch (RuntimeException e) {
                // A broken listener must never break the replay
            }
        }
        return item;
    }

    public void addWarningListener(Consumer<ParserWarningItem> listener) {
        warningListeners.add(listener);
    }

    public void removeWarningListener(Consumer<ParserWarningItem> listener) {
        warningListeners.remove(listener);
    }

    public synchronized void recordBatchProgress(int ignoredDelta, int currentWaiting) {
        if (ignoredDelta > 0) {
            ignoredCount += ignoredDelta;
        }
        waitingCount = Math.max(0, currentWaiting);
        updatedAt = now();
    }

    public synchronized void markReplayStarted() {
        Instant current = now();
        if (startedAt == null) {
            startedAt = current;
        }
        waitingCount = 0;
        updatedAt = current;
    }

    public synchronized void markReplayStopped() {
        waitingCount = 0;
        updatedAt = now();
    }

    public synchronized MetricsResponse toMetrics(String sandboxId) {
        double ratePercent = errorRatePercent();
        return new MetricsResponse(sandboxId, queriesReplayed, errorCount,
                ratePercent, lagMs, updatedAt);
    }

    public synchronized ReplayStatsResponse toStats(String sandboxId, SandboxStatus status) {
        long totalProcessed = appliedCount + failedCount + ignoredCount;
        return new ReplayStatsResponse(
                sandboxId,
                status,
                totalProcessed,
                appliedCount,
                failedCount,
                warnedCount,
                ignoredCount,
                waitingCount,
                errorRatePercent(),
                lagMs,
                startedAt,
                updatedAt);
    }

    private double errorRatePercent() {
        return (queriesReplayed == 0)
                ? 0.0
                : Math.round(errorCount * 10000.0 / queriesReplayed) / 100.0;
    }

    /** The newest errors first, at most 'limit' of them. */
    public synchronized List<SqlErrorItem> latestErrors(int limit) {
        List<SqlErrorItem> result = new ArrayList<>();
        for (SqlErrorItem item : errors) {
            if (result.size() >= limit) {
                break;
            }
            result.add(item);
        }
        return result;
    }

    /** The newest parser warnings first, at most 'limit' of them. */
    public synchronized List<ParserWarningItem> latestWarnings(int limit) {
        List<ParserWarningItem> result = new ArrayList<>();
        for (ParserWarningItem item : warnings) {
            if (result.size() >= limit) {
                break;
            }
            result.add(item);
        }
        return result;
    }

    private void touch(long newLagMs) {
        this.lagMs = newLagMs;
        this.updatedAt = now();
    }

    private static String normalizeIdentifier(String identifier) {
        String value = identifier.trim();
        if (value.length() >= 2 && value.charAt(0) == (char) 34 && value.charAt(value.length() - 1) == (char) 34) {
            return value.substring(1, value.length() - 1).replace(String.valueOf((char) 34) + (char) 34, String.valueOf((char) 34));
        }
        return value.toLowerCase(Locale.ROOT);
    }

    // Whole seconds only, like the contract's timestamps
    private static Instant now() {
        return Instant.now().truncatedTo(ChronoUnit.SECONDS);
    }
}
